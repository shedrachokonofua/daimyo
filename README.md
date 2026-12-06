# Daimyo

**A self-hosted, multi-tenant control plane that runs AI agents on your own Kubernetes cluster, each in its own microVM or WebAssembly sandbox, over REST, MCP, and A2A.**

Daimyo runs on your Kubernetes cluster. You declare an agent as a Kubernetes resource: what it runs, which operations it offers, and what it may reach. Daimyo then runs it in isolation, hands it only scoped, short-lived access, pauses risky tool calls for human approval, and writes every state change and authorization decision to an audit log.

An agent is a few lines of YAML:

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

And you call it from the CLI, the REST API, MCP, or A2A:

```bash
echo '{"prompt":"Check PR #42"}' > input.json
daimyoctl run acme/backend/reviewer.review -f input.json --follow
```

> **Status:** early (0.1, API group `v1alpha1`). Resource schemas and APIs may still change.

## What it does

- **Lets you choose each agent's sandbox.** Set `harness.kind` to give an agent its own Kata microVM with a full Linux environment, or to run it as a WebAssembly component on a shared [Molecule](https://github.com/shedrachokonofua/molecule) pool. Callers and tool policies are the same either way, but Molecule agents support fewer grant types (see [Where an agent runs](#where-an-agent-runs)).
- **Separates orgs from each other.** Each org gets its own Kubernetes namespaces, PostgreSQL row-level security, NATS account, OIDC issuer, and Cedar authorization policies.
- **Puts people in the loop.** Tool policy rules decide `allow`, `ask`, or `deny` for each call. An `ask` call waits until a person approves it. Workflows can include approval steps with forms.
- **Survives crashes.** Tasks, multi-turn sessions, and multi-step workflows are stored in PostgreSQL and resume after a restart. Idle sessions are archived to S3 and woken on the next message.
- **Speaks standard protocols.** REST with SSE (OpenAPI 3.1), an MCP `2026-07-28` server, and A2A `0.3.0`.
- **Keeps credentials out of agents.** Model keys, Git tokens, MCP credentials, HTTP secrets, S3 access, and Kubernetes ServiceAccounts never enter the agent's container or memory. The agent talks to a local proxy, and the proxy attaches the real credential. A prompt-injected agent can't leak a key it never had.
- **Leaves a trail you can verify.** Every state change and authorization decision goes into a per-org hash-chained audit log. Completed tasks are fingerprinted and archived for offline evaluation.

### Is it for you?

Daimyo was built by one person to run agents for several separate orgs and projects on a home Kubernetes cluster ([Aether](https://github.com/shedrachokonofua/aether)). It fits anyone in a similar spot: you already run your own cluster, you want agents working on more than one thing, and you want each one boxed in, with no keys it could leak.

It assumes a lot of infrastructure. A deployment needs Kubernetes with the Kata Containers runtime, PostgreSQL 17, NATS JetStream, S3-compatible storage, an OIDC provider, and a LiteLLM gateway. OpenBao is optional. There is no web console; you operate it with `daimyoctl`, the API, or an MCP client.

If you want one agent on one machine, this is more than you need. [Molecule](https://github.com/shedrachokonofua/molecule) on its own, or a plain agent CLI, will serve you better.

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


- **Kubernetes custom resources** hold what you declared. The controller compiles them into immutable, content-fingerprinted revisions.
- **PostgreSQL 17** owns everything transactional: quotas, budgets, leases, approvals, MCP tasks, webhook subscriptions, and the audit log, all behind row-level security.
- **NATS JetStream** carries CloudEvents 1.0 streams for live tailing, triggers, and workflow event waits.
- **S3** stores task archives, session checkpoints, artifacts, and org files.

`daimyo-server` is one binary with four roles (`api`, `engine`, `controller`, `outbox`). Run them together in one deployment or split them; singleton loops coordinate through PostgreSQL advisory locks.

## Running agents

### Where an agent runs

You choose the isolation per agent. Every option uses the same `Agent` resource, tool policies, and audit trail.

| Runtime | Isolation | Good for |
|---|---|---|
| **`molecule`** ([Molecule](https://github.com/shedrachokonofua/molecule) pool) | A fresh WebAssembly instance per run and per command, inside a shared `daimyo-molecule` runner | Many lightweight agents: research, triage, MCP orchestration, scripting. About 0.39 MiB of memory per agent while it waits on the model, and millisecond starts |
| **`claude-code`**, **`omp`**, **`strands`** | A dedicated Kata microVM pod (harness plus `daimyo-sidecar`) | Native toolchains, Docker or Nix builds, browser automation, a full Linux userland |
| **Your own image** | A dedicated Kata microVM pod speaking A2A `0.3.0` on `:8080` | Any agent framework, pinned by digest and checked with `daimyoctl conformance` |
| **`SandboxClass`** | A dedicated Kata microVM pod with a TTL, reaped automatically | On-demand dev environments for agents or people (`create`, streaming `exec`, file transfer) |

Molecule agents can hold `model`, `git`, `http`, `mcp`, and `s3` grants. The compiler refuses a Molecule agent that declares `kubernetes` or `tunnel` grants, read-write mounts, sandboxes, web tools, or `harness.image` (condition reason `HarnessUnsupported`). Within those limits, changing `harness.kind` moves an agent between the Wasm pool and a microVM without changing how callers reach it; Molecule runs support `durability.onLost: resume` for both one-shot tasks and session turns (streaming mid-turn checkpoints and workspace state to the S3 journal with the §8.7 MCP replay guard on resume), upload task artifacts natively via the built-in `mcp__daimyo__upload_artifact` tool (streaming files or `.tar`-packed directories from `/work` to `PUT /v1/tasks/{id}/artifacts/{name}` with the run's workload token), and access prefix-scoped org S3 buckets through the virtual `AWS_ENDPOINT_URL=http://s3.daimyo.internal` egress proxy (reusing the sidecar's prefix, `memory/` exclusion, and SigV4 re-signing rules).

### Resources

Everything is a Kubernetes custom resource in `daimyo.shdr.ch/v1alpha1`. The CRDs are generated from `crates/daimyo-types` (`daimyo-server crds`) and shipped in [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/).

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


More examples are in [`deploy/examples/`](deploy/examples/).

### Tasks, sessions, workflows, and memory

- **Tasks** run at most once, with JSON Schema validation of input and output, deadlines, cancellation, quotas, and a crash-recovery journal.
- **Sessions** are multi-turn conversations. The runtime stays warm while active; when idle, the workspace, checkpoint, and transcript are archived to S3. Sessions support `chat`, `warm`, `rewind`, `fork`, `upgrade`, file read and write, and background jobs.
- **Workflows** chain agent calls, human approvals, event waits, timers, CEL branches, `parallel`/`map`, loops, and sub-workflows. They can be declared as `Workflow` resources or run ad hoc as scripts.
- **Schedules and triggers** start tasks or workflows from cron, webhooks, or events.
- **Memory and files** give each org file storage and versioned Markdown memory stores with hybrid search. A daily consolidation pass keeps the stores tidy, and per-user conversation recall is available (`recall:search`, `recall:forget`).

## Security model

### No credentials in the agent

In a Kata pod, **`daimyo-sidecar`** listens on loopback only. The agent sends requests to the sidecar, and the sidecar checks the grant, attaches the real credential, and forwards the request. On the Wasm pool, **`daimyo-molecule`** enforces the grants it supports and the same tool policies in the host runtime, and the guest has no sockets at all.

<details>
<summary><strong>Sidecar ports and the grant each one serves</strong></summary>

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


A `tunnel` grant also lets the sidecar dial outbound workload tunnels, on any port except the reserved platform ports (`15000`–`15009`, `8080`).

</details>

### Identity, authorization, and audit

- **Identity:** people and services sign in through the OIDC issuers an org configures. Each task gets its own ES256-signed workload token from Daimyo's per-org issuer (`/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json`, and RFC 8693 token exchange at `/orgs/{org}/token`). Signing keys are local PEM files or OpenBao Transit.
- **Authorization:** every REST, A2A, MCP, and sandbox action is checked with Cedar against the schema (`crates/daimyo-authz/schema.cedarschema`), a baseline that orgs cannot override (`baseline.cedar`), and the org's own `Policy` resources.
- **Audit:** the per-org log is hash-chained, and `daimyoctl audit verify` checks the chain. `daimyoctl eval compare` compares archived task runs offline.

## Protocols

### MCP `2026-07-28` (`POST /mcp`)

A stateless Streamable HTTP server. Any `daimyo-server` replica can answer any request, so no sticky sessions are needed. OAuth protected-resource metadata (RFC 9728) is at `/.well-known/oauth-protected-resource`.

| Capability | Details |
|---|---|
| **Full control-plane toolset** | Agents, projects, tasks, sessions (`create`/`send`/`list`/`warm`/`rewind`/`fork`/`close`/`events_tail`), workflows, scripts, approvals, sandboxes (`create`/`exec`/`read_file`/`write_file`/`delete`), schedules, files, memory stores, and dreams — all Cedar-authorized. |
| **Unbuffered SSE & progress** | `sandbox_exec` and blocking `session_send(wait=true)` stream live `notifications/progress` frames and cancel cleanly on disconnect. |
| **MCP Tasks (SEP-2663)** | Clients advertising `io.modelcontextprotocol/tasks` receive Postgres-backed `CreateTaskResult` handles from `task_create`, async `session_send`, `workflow_start`, `workflow_run_script`, and `memory_dream`; open tool/workflow approvals surface as `input_required` elicitations resolved statelessly via `tasks/update`. |
| **MCP Events (SEP-3415)** | Catalog of `task.events`, `session.events`, `workflow.events`, and `approval.events` with portable cursors across **Poll** (`events/list`, `events/poll`), **SSE Stream** (`events/stream`), and **Webhooks** (`events/subscribe` / `events/unsubscribe` with `/.well-known/mcp-webhook-receiver.json` verification, Standard Webhooks `v1,` HMAC-SHA256 dual-sign rotation, and DNS/IP SSRF protection). |


### REST and SSE (`/v1/*`)

The OpenAPI 3.1 document is at `GET /v1/openapi.json`, and CI checks it against every mounted route. Errors are RFC 9457 `application/problem+json` with `Retry-After` where it applies. Event streams are CloudEvents 1.0 over SSE and resume with `Last-Event-ID`.

### A2A `0.3.0`

Each agent has an org-scoped Agent Card at `/a2a/{org}/{project}/{agent}/.well-known/agent-card.json` and a JSON-RPC endpoint at `POST /a2a/{org}/{project}/{agent}`.

## Getting started

### Use a running Daimyo with `daimyoctl`

```bash
# Point the CLI at your server and org, then sign in with the OIDC device flow
export DAIMYO_SERVER=https://daimyo.example.com DAIMYO_ORG=acme
daimyoctl login --issuer https://sso.example.com/realms/acme

# Run one task, or hold a conversation (targets are <org>/<project>/<agent>.<operation>)
daimyoctl run acme/backend/reviewer.review -f input.json --follow
daimyoctl chat acme/backend/reviewer.review

# Start a throwaway sandbox from a SandboxClass named shell
SB=$(daimyoctl sandbox create --class shell --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- bash -c 'uname -a && pwd'
daimyoctl sandbox rm "$SB"

# List pending approvals and a memory store, verify the audit chain, attest an image
daimyoctl approvals ls
daimyoctl memory ls engineering
daimyoctl audit verify
daimyoctl conformance my-registry/agent@sha256:... --agent agent.yaml --attest
```

### Develop locally

You need Rust (pinned in `rust-toolchain.toml`; edition 2024, MSRV 1.97), Docker or Colima, and [`go-task`](https://taskfile.dev). `nix develop` provides all of it.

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

# After changing SQL queries or migrations
task sqlx:prepare
```

Run the server with every role in one process:

```bash
daimyo-server --config /etc/daimyo/daimyo.toml serve --roles api,engine,controller,outbox --migrate
```

### Deploy to Kubernetes

The Helm chart is in [`deploy/helm/daimyo`](deploy/helm/daimyo).

1. Install the CRDs from [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/), or print them with `daimyo-server crds`.
2. Set Helm values for PostgreSQL (bundled CloudNativePG or external), NATS JetStream (bundled 3-replica subchart or external), S3, the signer (OpenBao or PEM), the LLM gateway, and the pinned harness and sidecar image digests.
3. Optional: turn on the Wasm pool with `molecule.enabled: true` and `molecule.agentComponent: molecule-agent@sha256:...`. See [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md).
4. Label every Daimyo resource with `daimyo.shdr.ch/instance: <controller.instance>`. The controller ignores resources without it.

## Repository layout

<details>
<summary><strong>Binaries, crates, harnesses, and SDKs</strong></summary>

| Path | Responsibility |
| --- | --- |
| `bins/daimyo-server` | Control-plane binary composing `api`, `engine`, `controller`, and `outbox` roles + `crds` generator. |
| `bins/daimyo-sidecar` | In-pod zero-credential loopback proxy (`15000`–`15009`), tool policy gate, and durable journal writer. |
| `bins/daimyo-molecule` | Wasmtime runner host executing `kind: molecule` Wasm agents on a shared high-density pool. |
| `bins/daimyoctl` | Operator and developer CLI + agent conformance attestation runner. |
| `crates/daimyo-types` | Shared IDs, CRDs, agent contract v1, CloudEvent envelopes, and RFC 9457 `Problem` types. |
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), migrations, RLS enforcement, advisory locks, outbox, MCP subscriptions. |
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
| `harness/` | Built-in harness images (`claude-code`, `omp`, `strands`, `workflow-runner`). |
| `sdk/` | Python (`sdk/python`) and TypeScript (`sdk/typescript`) agent SDKs. |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS, Molecule StatefulSet). |


</details>

## Further reading

- Design specification: [`docs/specs/2026-10-06-daimyo-v1-design.md`](docs/specs/2026-10-06-daimyo-v1-design.md)
- Molecule runtime: [`docs/specs/2026-10-25-molecule-runtime-design.md`](docs/specs/2026-10-25-molecule-runtime-design.md) and [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)
- Automatic memory: [`docs/specs/2026-11-23-automatic-memory-design.md`](docs/specs/2026-11-23-automatic-memory-design.md)
- Conformance kit and attestations: [`docs/ops/conformance-kit.md`](docs/ops/conformance-kit.md)
- Upgrades and migrations: [`docs/ops/upgrades.md`](docs/ops/upgrades.md)

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
