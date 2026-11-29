# Daimyo

**Self-hosted, multi-tenant AI agent control plane written in Rust.**

Daimyo gives organizations one declarative control plane to deploy, isolate, authenticate, approve, observe, and operate AI agents at scale — whether they run as custom containers speaking A2A, managed coding harnesses inside Kata microVMs, or ultra-dense WebAssembly components on a shared [Molecule](https://github.com/shedrachokonofua/molecule) runner pool.

- **Zero credentials inside agent containers:** Every LLM key, Git token, HTTP secret, MCP credential, S3 prefix, and Kubernetes ServiceAccount stays outside the sandbox in `daimyo-sidecar` (`127.0.0.1:15000–15009`) or the `daimyo-molecule` Wasm host. Compromised prompts and runaway shell commands cannot exfiltrate real secrets.
- **Two isolation planes, one contract:** Run high-isolation workloads in dedicated **Kata microVMs** (one VM per task/session) and high-density workloads as **WebAssembly components** on [`daimyo-molecule`](https://github.com/shedrachokonofua/molecule) (**~0.39 MiB** marginal RAM per active agent, **1,000 concurrent isolated agents in ~561 MiB**, **0 B RAM** while hibernated between turns).
- **Multi-tenant by construction:** Every `Org` is isolated independently across Kubernetes namespaces (`org-<org>` / `<org>-tasks`), PostgreSQL 17 Row-Level Security (`org_isolation`), dedicated NATS JetStream accounts, per-org ES256 OIDC issuers, and Cedar authorization policies.
- **Native MCP `2026-07-28`, A2A `0.3.0`, and REST/SSE:** Stateless Streamable HTTP MCP server with Postgres-backed **MCP Tasks (SEP-2663)**, **MCP Events (SEP-3415)** over Poll / SSE / Standard Webhooks, OpenAPI 3.1 REST, RFC 9457 errors, and CloudEvents 1.0 streams.
- **Durable orchestration & automatic memory:** Long-lived warm/cold sessions, multi-step CEL & script workflows, human approval gates with structured forms, ephemeral Kata dev sandboxes, cron schedules, versioned Markdown memory stores with Dreamer consolidation, and hash-chained audit logs.
- **Single Rust binary + Helm chart:** `daimyo-server` runs all control-plane roles (`api`, `engine`, `controller`, `outbox`) in one binary or split horizontally behind PostgreSQL advisory locks.

---

## Why Daimyo?

| | Ad-hoc agent scripts & single-tenant wrappers | Daimyo |
|---|---|---|
| **Secrets & credentials** | API keys & PATs in container env vars | **Zero secrets in guest memory** — localhost sidecar proxies & Wasm host grants |
| **Isolation & density** | Unsandboxed host shell, or 1 heavy container per turn | **Kata microVMs** for heavy isolation + **Molecule Wasm pools** (~0.39 MiB/active agent) |
| **Multi-tenancy** | Shared DB tables, shared cluster namespace | **Defense in depth:** K8s namespaces + Postgres 17 RLS + NATS accounts + per-org OIDC + Cedar |
| **Tool governance** | Trust-the-model prompts or brittle wrappers | **Host/sidecar policy gates** (`allow` / `ask` / `deny`) that park `ask` calls on human approval |
| **Protocol surface** | Bespoke REST endpoints | **REST + SSE (OpenAPI 3.1)**, **MCP `2026-07-28`** (Tasks + Events + Webhooks), **A2A `0.3.0`** |
| **Durability & audit** | Ephemeral logs lost on crash | **Crash-recovery journals**, S3 task fingerprints & offline eval, **hash-chained audit log** |

---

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
    ENG["engine role<br/>tasks, sessions, workflows, approvals, webhooks"]
    CTL["controller + outbox<br/>CRDs → immutable revisions, JetStream publisher"]
    PG[("PostgreSQL 17<br/>(RLS per org)")]
    NATS[("NATS JetStream<br/>(account per org)")]
  end

  subgraph EXEC["Execution planes"]
    KATA["&lt;org&gt;-tasks (Kata VM pods)<br/>daimyo-sidecar + agent"]
    SBX["&lt;org&gt;-tasks (Kata VM pods)<br/>ephemeral sandboxes"]
    MOL["daimyo-molecule<br/>Wasmtime runner pool"]
  end

  S3[("S3<br/>archives, files, artifacts, audit")]
  EXT["LLM Gateway · Git · MCP servers · OpenBao · K8s"]

  CLI & MCP & SVC --> API
  API <--> PG
  ENG <--> PG
  CTL <--> PG
  CTL --> NATS
  NATS --> ENG
  ENG -->|launch, exec, stream| KATA & SBX & MOL
  KATA -->|localhost sidecar proxies| EXT
  MOL -->|host-managed grants| EXT
  KATA & MOL -->|ES256 task JWT| API
  ENG --> S3
```

**Design split:**
- **Kubernetes CRDs** hold declarative intent, compiled by the controller into immutable, content-fingerprinted revisions.
- **PostgreSQL 17** owns transactional invariants — quotas, budgets, leases, approvals, MCP tasks, webhook subscriptions, and per-org hash-chained audit logs (protected by Row-Level Security).
- **NATS JetStream** carries CloudEvents 1.0 streams for live SSE tailing, triggers, and workflow event waits.
- **S3** stores immutable task archives, session checkpoints, artifacts, and org files.

---

## Execution Planes & Built-in Harnesses

Pick the isolation boundary per agent — every runtime shares the same CRD spec, grant model, tool policy engine, delegation, memory mounts, and audit trail:

| Runtime / Harness | Isolation unit | Best for |
|---|---|---|
| **`molecule`** ([Molecule](https://github.com/shedrachokonofua/molecule) Wasmtime pool) | Fresh Wasmtime store per run & per command inside `daimyo-molecule` | High-density coding, research, triage, and MCP agents (~0.39 MiB/active agent, ms starts, 0 B RAM idle) |
| **`claude-code`** / **`omp`** / **`omp-dev`** / **`strands`** | Dedicated **Kata microVM** pod (`daimyo-sidecar` + harness) | Heavy native toolchains, Docker/Nix builds, browser automation, full Linux userland |
| **Custom A2A image** | Dedicated **Kata microVM** pod speaking A2A `0.3.0` (`:8080`) | Bespoke agent frameworks pinned by digest and verified via `daimyoctl conformance` |
| **Ephemeral `SandboxClass`** | Dedicated **Kata microVM** pod with TTL clamping & auto-reaping | On-demand dev environments (`create`, streaming `exec`, file/tar transfer) for agents or humans |

---

## Declarative Agents at a Glance

Agents, policies, workflows, schedules, and sandbox classes are Kubernetes custom resources (`daimyo.shdr.ch/v1alpha1`) reconciled into immutable revisions:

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
    kind: molecule        # molecule | strands | claude-code | omp | omp-dev
    model: anthropic/claude-sonnet-4-5
    systemPrompt:
      inline: "Review pull requests concisely and cite exact file lines."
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
      model: { models: [anthropic/claude-sonnet-4-5], budgetUsd: 2 }
    - name: code
      git: { repos: [acme/backend], access: read }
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

Switch `harness.kind` between `molecule` (shared Wasmtime runner pool) and `strands` / `claude-code` / `omp` (Kata microVM pod with CPU/memory/workspace resources) without changing callers, grants, policies, or memory mounts.

### Declarative CRDs (`daimyo.shdr.ch/v1alpha1`)

Generated directly from `crates/daimyo-types` (`daimyo-server crds`) and bundled in [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/):

| Kind | Purpose |
| --- | --- |
| `Org` | Tenant boundary: namespaces, OIDC issuers, quotas, monthly budget, S3 bucket, OpenBao prefix, git identity, LLM gateway team. |
| `Project` | Logical grouping and default scoping inside an org. |
| `Agent` | Container image or harness spec, JSON Schema operations, grants, tool policies, sessions, memory mounts, triggers, endpoints. |
| `ConfigBundle` | Versioned prompts, skills (`SKILL.md`), and config files pinned into each compiled agent revision. |
| `SandboxClass` | Fixed image digest or `imageRepository` prefix, CPU/memory/workspace limits, and default/max TTLs. |
| `Workflow` | Multi-step orchestration: agent calls, human approvals with form schemas, event waits, durable timers, CEL `if` branches, `parallel`/`map`, loops, sub-workflows. |
| `Schedule` | 5-field cron triggers (IANA timezone + overlap policy) launching agent tasks or workflow runs. |
| `Policy` | Org-scoped Cedar authorization policies layered atop the compiled baseline (`crates/daimyo-authz/baseline.cedar`). |

---

## Zero-Credential Security Model

In every Kata task or session pod, **`daimyo-sidecar`** binds loopback-only listeners and terminates/re-signs every outbound grant. On Wasm pools, **`daimyo-molecule`** enforces the identical grant and policy contract directly in the host runtime with zero sockets exposed to guest Wasm memory.

| Sidecar loopback port | Grant / role |
| --- | --- |
| `127.0.0.1:15000` | Sidecar readiness (`/readyz`), input delivery, and durable journal position. |
| `127.0.0.1:15001` | **Model proxy** (`model` grant) — virtual keys & per-task USD budget enforcement. |
| `127.0.0.1:15002` | **Git proxy** (`git` grant) — scoped repo allowlist, read/write separation, org/per-agent bot tokens. |
| `127.0.0.1:15003` | **Daimyo API proxy** — injects the task's ES256 workload JWT for delegation, artifacts, and sandboxes. |
| `127.0.0.1:15004` | **HTTP proxy** (`http` grant) — OpenBao secret headers or audience-scoped task tokens. |
| `127.0.0.1:15006` | **MCP proxy** (`mcp` grant + built-in Daimyo MCP) — filters `tools/list`, enforces glob allowlists & `allow`/`ask`/`deny` policies, parks `ask` calls on approvals. |
| `127.0.0.1:15007` | **S3 proxy** (`s3` grant) — prefix-scoped org bucket access with placeholder guest credentials. |
| `127.0.0.1:15008` | **Tool-decision hook** — evaluates built-in harness tool calls against agent policy rules. |
| `127.0.0.1:15009` | **Kubernetes API proxy** (`kubernetes` grant) — Secret-bound ServiceAccount forwarding. |

`tunnel` grants additionally allow the sidecar to dial outbound workload tunnels without touching any reserved platform port (`15000`–`15009`, `8080`).

### Identity, Authorization & Audit

- **OIDC everywhere:** Humans and services authenticate with org-configured OIDC issuers; every task receives its own ES256-signed workload JWT minted by Daimyo's per-org issuer (`/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json`, and RFC 8693 token exchange at `/orgs/{org}/token`), backed by local PEM keys or OpenBao Transit.
- **Cedar authorization:** Every REST, A2A, MCP, and sandbox action is evaluated against `crates/daimyo-authz/schema.cedarschema`, the non-overridable baseline (`baseline.cedar`), and org `Policy` CRs.
- **Tamper-evident audit & reproducible evals:** Every state transition and authz decision writes to a per-org hash-chained audit log verifiable via `daimyoctl audit verify`. Completed tasks are fingerprinted and archived to S3 for offline evaluation (`daimyoctl eval compare`).

---

## Full Protocol Support: MCP `2026-07-28`, A2A & REST/SSE

### MCP `2026-07-28` (`POST /mcp`)

Stateless Streamable HTTP across `daimyo-server` replicas (no sticky sessions; RFC 9728 OAuth protected resource metadata at `/.well-known/oauth-protected-resource`):

| Capability | Details |
|---|---|
| **Full control-plane toolset** | Agents, projects, tasks, sessions (`create`/`send`/`list`/`warm`/`rewind`/`fork`/`close`/`events_tail`), workflows, scripts, approvals, sandboxes (`create`/`exec`/`read_file`/`write_file`/`delete`), schedules, files, memory stores, and dreams — all Cedar-authorized. |
| **Unbuffered SSE & progress** | `sandbox_exec` and blocking `session_send(wait=true)` stream live `notifications/progress` frames and cancel cleanly on disconnect. |
| **MCP Tasks (SEP-2663)** | Clients advertising `io.modelcontextprotocol/tasks` receive Postgres-backed `CreateTaskResult` handles from `task_create`, async `session_send`, `workflow_start`, `workflow_run_script`, and `memory_dream`; open tool/workflow approvals surface as `input_required` elicitations resolved statelessly via `tasks/update`. |
| **MCP Events (SEP-3415)** | Catalog of `task.events`, `session.events`, `workflow.events`, and `approval.events` with portable cursors across **Poll** (`events/list`, `events/poll`), **SSE Stream** (`events/stream`), and **Webhooks** (`events/subscribe` / `events/unsubscribe` with `/.well-known/mcp-webhook-receiver.json` verification, Standard Webhooks `v1,` HMAC-SHA256 dual-sign rotation, and DNS/IP SSRF protection). |

### REST + SSE (`/v1/*`) & A2A `0.3.0`

- **REST + SSE:** Full OpenAPI 3.1 specification at `GET /v1/openapi.json` (verified in CI against every mounted Axum route), RFC 9457 `application/problem+json` errors with `Retry-After` headers, and CloudEvents 1.0 SSE with `Last-Event-ID` resume.
- **A2A facade:** Org-scoped Agent Cards and JSON-RPC endpoints at `/a2a/{org}/{project}/{agent}/.well-known/agent-card.json` and `POST /a2a/{org}/{project}/{agent}`.

---

## Durable Execution, Workflows & Memory

- **Tasks:** At-most-once execution with JSON Schema input/output validation, deadlines, cancellation, quotas, crash-recovery journals, and CloudEvents SSE.
- **Sessions:** Multi-turn conversations with warm runtimes while active and cold S3 archival (workspace snapshot + checkpoint + transcript) when idle; supports `chat`, `warm`, `rewind`, `fork`, `upgrade`, file read/write, and background jobs.
- **Workflows & scripts:** Declarative `Workflow` CRs plus ad-hoc script workflows (`workflow-scripts:run`), human approval gates with structured form schemas, CEL expressions, timers, and webhook/event/cron triggers.
- **Sandboxes:** Ephemeral Kata VMs provisioned from `SandboxClass` definitions (`create`, streaming `exec`, file/tar transfer, TTL clamping, automatic reaping).
- **Memory & files:** Org file storage (`files`), versioned Markdown memory stores (`memory-stores`) with hybrid semantic + reranked search, automatic daily Dreamer/Observer consolidation upkeep, and per-user conversation Recall (`recall:search`, `recall:forget`).

---

## Quickstart

### Operate with `daimyoctl`

```bash
# Authenticate via OIDC device flow
daimyoctl login --server https://daimyo.example.com --org acme

# Run a one-shot task or hold a multi-turn session
daimyoctl run reviewer --op review --input '{"prompt":"Check PR #42"}' --follow
daimyoctl chat reviewer

# Spin up an ephemeral Kata dev sandbox
SB=$(daimyoctl sandbox create --class dev --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- bash -c 'uname -a && pwd'
daimyoctl sandbox rm "$SB"

# Resolve parked approvals, search memory, verify audit chain, or attest an image
daimyoctl approvals list
daimyoctl memory search --store engineering "deployment policy"
daimyoctl audit verify
daimyoctl conformance my-registry/agent@sha256:... --agent agent.yaml --attest
```

### Local Development

Prerequisites: Rust (`rust-toolchain.toml`, edition 2024 / MSRV 1.97), Docker/Colima, and [`go-task`](https://taskfile.dev) (or `nix develop`).

```bash
git clone https://github.com/shedrachokonofua/daimyo && cd daimyo

# Materialize the pinned Molecule source from GitHub (override with MOLECULE_GIT_URL if mirroring internally)
bash scripts/prepare-molecule.sh

# Start local PostgreSQL 17, NATS JetStream, and S3 (deploy/dev/compose.yaml)
task dev:up

# Build from the committed .sqlx offline cache
task build

# Format, lint (clippy -D warnings), and run tests
task fmt
task lint
task test

# Refresh .sqlx query metadata after changing SQL queries or migrations
task sqlx:prepare

# Print all generated Kubernetes CRDs
cargo run -p daimyo-server -- crds
```

`daimyo-server` runs all control-plane roles in a single deployment (coordinating singleton loops via PostgreSQL advisory locks) or split per role:

```bash
daimyo-server --config /etc/daimyo/daimyo.toml serve --roles api,engine,controller,outbox --migrate
```

### Kubernetes Deployment (Helm)

Install via the bundled Helm chart in [`deploy/helm/daimyo`](deploy/helm/daimyo):

1. Install CRDs from [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/) (or `daimyo-server crds`).
2. Configure PostgreSQL (bundled CloudNativePG or external), NATS JetStream (bundled 3-replica subchart or external), S3 storage, OpenBao/PEM signer, LLM gateway upstream, and pinned harness/sidecar image digests in Helm values.
3. Optional: enable the high-density Wasm runner pool with `molecule.enabled: true` and `molecule.agentComponent: molecule-agent@sha256:...` (see [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)).
4. Label every Daimyo CR (`Org`, `Project`, `Agent`, `ConfigBundle`, `SandboxClass`, `Workflow`, `Schedule`, `Policy`) with `daimyo.shdr.ch/instance: <controller.instance>` so the controller reconciles it.

---

## Workspace Layout

| Path | Responsibility |
| --- | --- |
| `bins/daimyo-server` | Control-plane binary composing `api`, `engine`, `controller`, and `outbox` roles + `crds` generator. |
| `bins/daimyo-sidecar` | In-pod zero-credential loopback proxy (`15000`–`15009`), tool policy gate, and durable journal writer. |
| `bins/daimyo-molecule` | Wasmtime runner host executing `kind: molecule` Wasm agents on a shared high-density pool. |
| `bins/daimyoctl` | Operator and developer CLI + agent conformance attestation runner. |
| `crates/daimyo-types` | Shared IDs, CRDs, agent contract v1, CloudEvent envelopes, and RFC 9457 `Problem` types. |
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), 68 migrations, RLS enforcement, advisory locks, outbox, MCP subscriptions. |
| `crates/daimyo-api` | Axum REST/SSE router, OpenAPI 3.1 generator, A2A facade, and MCP `2026-07-28` server. |
| `crates/daimyo-engine` | Task/session state machines, admission, budgets, quotas, durable recovery, and memory upkeep. |
| `crates/daimyo-workflow` | Workflow runner, step scheduler, approvals, timers, and script execution. |
| `crates/daimyo-expr` | CEL expression compilation and evaluation for workflow branching and transforms. |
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
| `harness/` | Built-in harness images (`claude-code`, `omp`, `omp-dev`, `strands`, `workflow-runner`). |
| `sdk/` | Python (`sdk/python`) and TypeScript (`sdk/typescript`) agent SDKs. |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS, Molecule StatefulSet). |

---

## Further Reading

- Architecture & v1 design specification: [`docs/specs/2026-10-06-daimyo-v1-design.md`](docs/specs/2026-10-06-daimyo-v1-design.md)
- Molecule Wasm runtime: [`docs/specs/2026-10-25-molecule-runtime-design.md`](docs/specs/2026-10-25-molecule-runtime-design.md) & [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)
- Automatic memory & Dreamer upkeep: [`docs/specs/2026-11-23-automatic-memory-design.md`](docs/specs/2026-11-23-automatic-memory-design.md)
- Conformance kit & attestations: [`docs/ops/conformance-kit.md`](docs/ops/conformance-kit.md)
- Upgrade & migration notes: [`docs/ops/upgrades.md`](docs/ops/upgrades.md)

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
