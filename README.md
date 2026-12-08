# Daimyo

**A self-hosted, multi-tenant control plane for running AI agents in production on your own Kubernetes cluster.**

Think of the infrastructure layer behind AWS Bedrock AgentCore or Claude Managed Agents — isolated sandboxes, short-lived per-task credentials, durable multi-turn state, memory, human approvals, event routing, and audit trails — built to run on infrastructure you own, with any model and any agent runtime, over standard protocols (REST/SSE, MCP `2026-07-28`, and A2A `0.3.0`).

You declare an agent once as a Kubernetes resource (or through the API). Daimyo compiles it into an immutable revision, isolates every run in a Kata microVM or a WebAssembly sandbox, keeps every secret outside the agent's address space, persists all runtime state in PostgreSQL, and records every authorization decision and state transition in a verifiable hash-chained audit log.

> **Status:** early (`0.1`, API group `v1alpha1`). Schemas and APIs are actively evolving.

---

## Why Daimyo

Most agent tooling splits into two worlds: in-process frameworks that hold API keys in memory and lose state on crash, or proprietary cloud runtimes locked to one vendor. Daimyo treats AI agents like serious distributed workloads:

### 1. Zero credentials inside the agent — and right-sized isolation per workload
No LLM key, Git token, MCP secret, OAuth2 client secret, S3 key, or Kubernetes ServiceAccount ever enters an agent's container, filesystem, or Wasm memory. Local proxies enforce grants, budgets, and tool policies *outside* the sandbox and inject credentials only on the outbound hop. A prompt-injected agent cannot exfiltrate a secret it never held.

Choose the isolation boundary per agent with one field (`harness.kind`):
- **WebAssembly ([Molecule](https://github.com/shedrachokonofua/molecule) pool)** for lightweight triage, research, and MCP orchestration — millisecond starts, ~0.39 MiB memory while waiting on a model, zero guest sockets.
- **Kata microVMs** (`claude-code`, `omp`, `strands`, or your own A2A container image) when an agent needs native compilers, Docker/Nix builds, browser automation, or a full Linux userland.

Both runtimes share the same `Agent` spec, grants, tool approval gates, session semantics, memory mounts, and callers.

### 2. One durable model from one-shot tasks to virtual actors to bounded swarms
Daimyo scales cleanly across three execution shapes — all persisted in PostgreSQL and resumable across crashes and rolling updates:
- **Tasks:** At-most-once runs with JSON Schema I/O, hard deadlines and USD budgets, crash-recovery journaling, and content-fingerprinted S3 archives for offline evaluation.
- **Sessions as virtual actors:** Address long-lived agents by stable logical key (`incident:talos-psi`, `pr:42`) with serialized single-turn mailboxes, durable live mid-turn steering, `fork`/`rewind`, transparent hibernation to S3 at zero idle compute, and self-scheduled durable alarms that wake a sleeping actor hours or days later.
- **Runtime swarms:** Spin up dynamic groups of specialist sessions under a single spend ceiling, TTL, causal hop limit, concurrency cap, and atomic `:close` — communicating through an addressed message log with server-verified authorship and coordinating over a self-healing CAS work-item ledger with DAG dependencies and expiring leases.

### 3. Curated working memory paired with SQL-queryable execution recall
Instead of hiding history behind opaque RAG dumps, Daimyo separates **curated working memory** from **full execution traces** and gives agents progressive tools to inspect both:
- **Attachable working stores (L0/L1):** Versioned Markdown stores with explicit ownership (personal vs shared team handbooks), attached per task, session, or swarm member with `read`/`write` access, per-attachment instructions, optimistic CAS patching, and domain-agnostic background upkeep (observer, dreamer, checker).
- **SQL-queryable execution recall (L2):** Every finished turn and structured tool call/result is scrubbed of secrets and indexed in PostgreSQL. Agents start light (`recall_list` → `recall_read` → `recall_search`) and escalate to `recall_query` — a `sqlparser`-validated read-only Postgres `SELECT` combining GIN full-text search, `pg_trgm` fuzzy/ID matching, `pgvector` semantic similarity, joins, and window functions across their authorized history.

### 4. Deterministic control around autonomous work
LLMs shouldn't be in the loop for things that should be deterministic, and autonomous runs shouldn't have unbounded blast radius.
- **Hybrid workflows:** Mix autonomous `agent` turns and bounded parallel `swarm` fan-outs with **0-LLM `call` steps** (direct HTTP/MCP calls with secret or OAuth2 auth), CEL conditions, durable timers, event waits, loops/maps, and human approval forms.
- **Policy & approvals at the tool boundary:** Every MCP and harness tool call evaluates `allow`, `ask`, or `deny` rules outside the sandbox; an `ask` call parks cleanly until a human approves it.
- **Event-native convergence:** Parameterized HMAC webhooks and NATS JetStream triggers support keyed deduplication, cooldowns, and event batching — converging related events onto the same keyed session or swarm and dropping stale wakes with zero LLM spend.

### 5. Real multi-tenancy and verifiable provenance
Organizations are isolated in independent layers: dedicated Kubernetes namespaces, PostgreSQL 17 row-level security, separate NATS JetStream accounts, per-org ES256 OIDC workload issuers, Cedar authorization (non-overridable baseline + org `Policy` resources), `private` vs `external` agent trust boundaries, and a per-org hash-chained audit log you can verify offline (`daimyoctl audit verify`).

### Is it for you?

Daimyo was built by one person to run autonomous and event-driven agents for several separate orgs and products on a home Kubernetes cluster ([Aether](https://github.com/shedrachokonofua/aether)). It fits if you already operate Kubernetes, want multiple agents and tenants sharing a cluster safely, and care deeply about isolation, spend ceilings, durability, and auditability.

It expects real infrastructure: Kubernetes with Kata Containers, PostgreSQL 17, NATS JetStream, S3-compatible storage, an OIDC provider, and a LiteLLM gateway (OpenBao is optional). There is no built-in web UI — you operate it through `daimyoctl`, REST/SSE, or any MCP client.

If you just want a single agent on a laptop, this is more control plane than you need; [Molecule](https://github.com/shedrachokonofua/molecule) standalone or a local CLI will serve you better.

---

## What it looks like

### Declare an agent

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
    kind: molecule        # molecule (Wasm) | claude-code | omp | strands (Kata VM)
    model: anthropic/claude-sonnet-5-5
    fallbackModels: [openai/gpt-5-mini]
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
      model: { models: [anthropic/claude-sonnet-5-5, openai/gpt-5-mini], budgetUsd: 2 }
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

### Run tasks, keyed actors, and bounded swarms

```bash
# One-shot task
echo '{"prompt":"Check PR #42"}' > input.json
daimyoctl run acme/backend/reviewer.review -f input.json --follow

# Long-lived virtual actor addressed by logical key (hibernates when idle, wakes on next message)
daimyoctl chat acme/backend/reviewer.review --key pr:42
daimyoctl sessions alarms set "$SESSION_ID" --delay-seconds 900 --message "Recheck CI status"

# Dynamic specialist swarm with a hard $5 ceiling and live SSE tail
SWARM=$(daimyoctl swarms create --project backend --key incident:42 \
  --budget-usd 5 --ttl 2h \
  --member logs.chat:logs --member verifier.chat:verifier:warm -o json | jq -r .id)
daimyoctl swarms post "$SWARM" --to logs --body "Investigate elevated 5xx on checkout"
daimyoctl swarms events "$SWARM" --follow
daimyoctl swarms close "$SWARM"
```

### Wrap a parallel swarm with deterministic gates

A `Workflow` lets autonomous specialists explore in parallel inside a bounded `swarm` step, while keeping human approvals and external writes deterministic:

```yaml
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
  - id: open-ticket
    condition: 'steps.approve-remediation.output.decision == "approve"'
    then:
      - id: create-issue
        call: # Deterministic 0-LLM HTTP call using a Workflow grant
          grant: tracker
          method: POST
          path: '"/v1/issues"'
          body: '{"title": input.alertName, "summary": sanitize_markdown(steps.investigate.output.lastOwnerMessage)}'
```

### Query execution history with real SQL (`recall_query`)

Agents don't have to guess from fuzzy embeddings alone — they can query their own tenant- and owner-scoped `conversations`, `turns`, and `tool_calls` directly with validated read-only PostgreSQL SQL:

```sql
-- Find recent tool failures matching an error code, ranked with semantic relevance
SELECT c.conversation, tc.turn_seq, tc.tool_name, tc.at,
       snippet(tc.result_summary, 'connection pool') AS excerpt
FROM tool_calls tc
JOIN conversations c USING (conversation)
WHERE tc.ok = false
  AND tc.at >= NOW() - INTERVAL '14 days'
  AND (tc.result_summary ILIKE '%ECONNREFUSED%' OR semantic_score(tc.task_id, 'database pool exhaustion') > 0.65)
ORDER BY tc.at DESC
LIMIT 20
```

Recalled tool results are automatically scrubbed of secrets and wrapped in `<untrusted_tool_result>` envelopes so historical data is never mistaken for instructions.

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
    ENG["engine role<br/>tasks, virtual-actor sessions, swarms,<br/>workflows, alarms, approvals, recall, triggers"]
    CTL["controller + outbox<br/>CRDs → immutable revisions, JetStream publisher"]
    PG[("PostgreSQL 17<br/>(RLS per org, pg_trgm, pgvector)")]
    NATS[("NATS JetStream<br/>(account per org)")]
  end

  subgraph EXEC["Execution planes"]
    KATA["&lt;org&gt;-tasks (Kata microVM pods)<br/>daimyo-sidecar + agent"]
    SBX["&lt;org&gt;-tasks (Kata microVM pods)<br/>ephemeral sandboxes"]
    MOL["daimyo-molecule<br/>Wasmtime runner pool"]
  end

  S3[("S3<br/>covering snapshots, zstd archives, files, bundles")]
  EXT["LLM Gateway · Git · MCP servers · OpenBao · K8s"]

  CLI & MCP & SVC --> API
  API <--> PG
  ENG <--> PG
  CTL <--> PG
  CTL --> NATS
  NATS --> ENG
  ENG -->|launch, wake, steer, exec, stream| KATA & SBX & MOL
  KATA -->|localhost sidecar proxies| EXT
  MOL -->|host-managed grants| EXT
  KATA & MOL -->|ES256 workload JWT| API
  ENG --> S3
```

The state split is deliberate:
- **Kubernetes CRDs** (or API-managed writes) hold declared config, compiled into immutable, content-fingerprinted revisions.
- **PostgreSQL 17** owns every transactional invariant — quotas, budgets, leases, keyed activations, swarm work items, alarms, approvals, recall indices, MCP tasks/webhooks, and the hash-chained audit log — behind per-org RLS.
- **NATS JetStream** carries CloudEvents 1.0 streams (`ext`, `tasks`, `swarms`, `workflows`) for triggers, event waits, and live streaming.
- **S3** stores covering cold-session snapshots, zstd-compressed task archives, artifacts, S3-backed `ConfigBundle`s, and org files.

`daimyo-server` is a single Rust binary with four roles (`api`, `engine`, `controller`, `outbox`). Run them together or scale them independently; singleton loops coordinate via PostgreSQL advisory locks.

---

## Execution planes & resources

### Where an agent runs

| Runtime | Isolation | Best for |
| --- | --- | --- |
| **`molecule`** ([Molecule](https://github.com/shedrachokonofua/molecule) pool) | Fresh WebAssembly instance per run/command on a shared `daimyo-molecule` host (zero guest sockets) | High-density lightweight agents, swarm specialists, research, triage, MCP orchestration (~0.39 MiB idle, ms startup) |
| **`claude-code`**, **`omp`**, **`strands`** | Dedicated Kata microVM pod (`daimyo-sidecar` + harness + always-on static Nix) | Native toolchains, Docker/Nix builds, browser automation, full Linux userland |
| **Custom image** | Dedicated Kata microVM pod speaking A2A `0.3.0` on `:8080` | Any agent framework, pinned by digest and verified via `daimyoctl conformance` |
| **`SandboxClass`** | Dedicated Kata microVM pod with TTL reaper | On-demand dev/exec environments for agents or humans (`create`, streaming `exec`, tar `cp`) |

**Molecule Wasm capabilities & limits:**
- Supports `model` (including `fallbackModels`), `git`, `http`, `mcp`, and prefix-scoped `s3` grants (via virtual `AWS_ENDPOINT_URL=http://s3.daimyo.internal` with SigV4 re-signing), multimodal image `read_file`, bundled WASI P2 `everystate.wasm` (TLA+ checker), live mid-turn steering, built-in `daimyo` MCP tools (`memory_*`, `recall_*`, `swarm_*`, `session_alarm_*`, `upload_artifact`, delegation), and `durability.onLost: resume` with S3 checkpoints and MCP replay protection.
- Refuses `kubernetes` or `tunnel` grants, read-write mounts, sandboxes, web tools, or `harness.image` at compile time (`HarnessUnsupported`).

### Declarative & API-managed resources (`daimyo.shdr.ch/v1alpha1`)

Generated from `crates/daimyo-types` (`daimyo-server crds`) and shipped in [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/). Agents, Projects, Workflows, Schedules, and S3-backed ConfigBundles can be managed either via GitOps CRDs or directly through REST, MCP, and `daimyoctl`. More examples live in [`deploy/examples/`](deploy/examples/).

| Kind | Purpose |
| --- | --- |
| `Org` | Tenant boundary: namespaces, OIDC issuers, quotas, monthly budget, S3 bucket, OpenBao path, git identity, LLM gateway team, external-agent host allowlist. |
| `Project` | Logical grouping and default scoping inside an org. |
| `Agent` | Harness or image spec, JSON Schema operations, `trust` boundary, grants, tool policies, sessions, memory mounts, triggers (task / keyed session / swarm), endpoints. |
| `ConfigBundle` | Versioned prompts, skills (`SKILL.md`), and config files (inline or S3-backed) pinned into compiled revisions. |
| `SandboxClass` | Fixed image digest or `imageRepository` prefix, CPU/memory/workspace limits, and default/max TTLs. |
| `Workflow` | Multi-step graph or script: `agent`, `swarm`, 0-LLM `call`, `approval`, `waitEvent`, `timer`, `condition`, `parallel`, `map`, `loop`, sub-workflows, and keyed/batched triggers. |
| `Schedule` | 5-field cron triggers (IANA timezone + DST-safe slot resolution + overlap policy) launching tasks or workflows. |
| `Policy` | Org-scoped Cedar authorization policies layered atop the non-overridable baseline. |

---

## Security model

### Sidecar & host-managed grant enforcement

In Kata pods, **`daimyo-sidecar`** listens on loopback only; the agent sends unauthenticated local requests and the sidecar checks grants and tool policies, attaches the real credential, and forwards upstream. In the Wasm pool, **`daimyo-molecule`** reuses the exact same policy, approval, journal, and snapshot machinery inside the host runtime while guests have no network sockets at all.

<details>
<summary><strong>Sidecar loopback ports and grant proxies</strong></summary>

| Sidecar loopback port | Grant / role |
| --- | --- |
| `127.0.0.1:15000` | Readiness (`/readyz`), input delivery, and durable journal position. |
| `127.0.0.1:15001` | **Model proxy** (`model` grant) — virtual keys & per-task / per-swarm USD budget enforcement. |
| `127.0.0.1:15002` | **Git proxy** (`git` grant) — scoped repo allowlist, read/write separation, org/per-agent bot tokens. |
| `127.0.0.1:15003` | **Daimyo API proxy** — injects the workload's ES256 JWT for delegation, artifacts, sandboxes, swarms, and alarms. |
| `127.0.0.1:15004` | **HTTP proxy** (`http` grant) — OpenBao secret headers, OAuth2 client-credentials, or audience-scoped task tokens. |
| `127.0.0.1:15006` | **MCP proxy** (`mcp` grant + built-in `daimyo` MCP) — filters `tools/list`, enforces glob allowlists & `allow`/`ask`/`deny` policies, parks `ask` calls on approvals. |
| `127.0.0.1:15007` | **S3 proxy** (`s3` grant) — prefix-scoped org bucket access with placeholder guest credentials. |
| `127.0.0.1:15008` | **Tool-decision hook** — evaluates built-in harness tool calls against agent policy rules. |
| `127.0.0.1:15009` | **Kubernetes API proxy** (`kubernetes` grant) — Secret-bound ServiceAccount forwarding. |

A `tunnel` grant also permits outbound workload tunnels on any port outside the reserved platform range (`15000`–`15009`, `8080`).

</details>

### Trust boundaries, identity, Cedar, and audit

- **Trust boundaries (`trust: private | external`):** Agents touching untrusted external surfaces can be marked `external` (governed by `Org.spec.externalAgents` host allowlists). External agents cannot attach org memory, cannot call peer swarm tools directly (their final output auto-posts to a configured `replyTo` alias), and cannot self-schedule alarms.
- **Prompt-injection containment:** Cross-member swarm messages (`<swarm_message>`), work-item wakes (`<swarm_item>`), scheduled alarms (`<session_alarm>`), and recalled tool outputs (`<untrusted_tool_result>`) are framed in explicit untrusted envelopes with escaped payloads. Every swarm event carries a server-stamped `authorKind` (`user | service | member | engine`) so downstream triggers can enforce rules like `event.data.authorKind == "user"` before waking privileged agents.
- **Workload identity & Cedar:** Humans and services sign in via org OIDC issuers; every workload receives a short-lived ES256 JWT from Daimyo's per-org issuer (`/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json`, RFC 8693 token exchange at `/orgs/{org}/token`), signed with local PEM keys or OpenBao Transit. Every action is evaluated in Cedar against [`schema.cedarschema`](crates/daimyo-authz/schema.cedarschema), the non-overridable [`baseline.cedar`](crates/daimyo-authz/baseline.cedar), and org `Policy` CRs.
- **Verifiable audit & eval:** Every authorization decision and state transition lands in a per-org hash-chained audit log (`daimyoctl audit verify`, daily S3 export). Archived task runs can be compared across revisions offline with `daimyoctl eval compare`.

---

## Protocols

| Protocol | Endpoint | Highlights |
| --- | --- | --- |
| **MCP `2026-07-28`** | `POST /mcp` | Stateless Streamable HTTP (no sticky sessions), RFC 9728 OAuth discovery. Full control-plane toolset (agents, tasks, sessions, swarms, workflows, scripts, approvals, sandboxes, schedules, files, memory, `recall_*`), unbuffered SSE progress, **SEP-2663 Tasks** (approvals surface as `input_required` elicitations), and **SEP-3415 Events** (Poll, SSE Stream, and Standard Webhooks `v1,` HMAC-SHA256 delivery with SSRF protection). |
| **REST & SSE** | `/v1/*` | OpenAPI 3.1 served at `GET /v1/openapi.json` (CI-verified against mounted routes), RFC 9457 `application/problem+json` errors, resumable CloudEvents 1.0 SSE streams (`Last-Event-ID` / `?after=`). |
| **A2A `0.3.0`** | `/a2a/{org}/{project}/{agent}` | Per-agent Agent Card at `/.well-known/agent-card.json` and JSON-RPC execution endpoint. |

---

## Getting started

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
task fmt && task lint && task test

# Refresh .sqlx offline metadata after changing SQL queries or migrations
task sqlx:prepare
```

Run every control-plane role in one process:

```bash
daimyo-server --config /etc/daimyo/daimyo.toml serve --roles api,engine,controller,outbox --migrate
```

### Deploy to Kubernetes

The production Helm chart is in [`deploy/helm/daimyo`](deploy/helm/daimyo):

1. Install CRDs from [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/) (or emit them via `daimyo-server crds`).
2. Configure Helm values for PostgreSQL (bundled CloudNativePG or external), NATS JetStream (bundled 3-replica subchart or external), S3, the signer (OpenBao Transit or PEM), the LLM gateway, and pinned harness/sidecar digests.
3. Optional: enable the Wasm pool with `molecule.enabled: true` and `molecule.agentComponent: molecule-agent@sha256:...` (see [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)).
4. Label every Daimyo resource with `daimyo.shdr.ch/instance: <controller.instance>`.

### Common `daimyoctl` commands

```bash
export DAIMYO_SERVER=https://daimyo.example.com DAIMYO_ORG=acme
daimyoctl login --issuer https://sso.example.com/realms/acme

# Tasks, keyed sessions, and durable alarms
daimyoctl run acme/backend/reviewer.review -f input.json --follow
daimyoctl sessions create acme/backend/reviewer.review --key pr:42
daimyoctl sessions ls --state open --key pr:42
daimyoctl sessions alarms ls "$SESSION_ID"

# Swarms
daimyoctl swarms ls --project backend --state open
daimyoctl swarms items "$SWARM_ID"
daimyoctl swarms events "$SWARM_ID" --follow

# Sandboxes, approvals, memory, audit, and conformance
SB=$(daimyoctl sandbox create --class shell --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- uname -a
daimyoctl sandbox rm "$SB"
daimyoctl approvals ls
daimyoctl memory ls engineering
daimyoctl audit verify
daimyoctl conformance my-registry/agent@sha256:... --agent agent.yaml --attest
```

---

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
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), migrations, RLS enforcement, advisory locks, outbox, recall indices, MCP subscriptions. |
| `crates/daimyo-api` | Axum REST/SSE router, OpenAPI 3.1 generator, A2A `0.3.0` facade, and MCP `2026-07-28` server. |
| `crates/daimyo-engine` | Task, keyed session, and runtime swarm state machines, spend ceilings, quotas, durable steering/recovery, memory upkeep, and L2 SQL recall. |
| `crates/daimyo-workflow` | Declarative & script workflow engine (`agent`, `swarm`, `call`, `approval`, `waitEvent`, `timer`), triggers, alarms, and schedules. |
| `crates/daimyo-workload` | Shared workload grant contracts, built-in MCP tool handlers, and sidecar/molecule wire helpers. |
| `crates/daimyo-expr` | CEL compilation and evaluation (`sha256()`, `slug()`, `sanitize_markdown()`) for workflows, triggers, and transforms. |
| `crates/daimyo-cron` | 5-field cron scheduling in IANA timezones with DST-safe slot resolution. |
| `crates/daimyo-launcher` | Runtime backends (Kata Kubernetes pods + Molecule Wasm runner dispatch). |
| `crates/daimyo-sandbox` | `SandboxClass` lifecycle, pod manifests, exec streaming, file/tar I/O, and TTL reaper. |
| `crates/daimyo-broker` | Short-lived credential minting and revocation (LLM virtual keys, Git tokens, OpenBao secrets, S3, K8s). |
| `crates/daimyo-identity` | Per-org OIDC issuer (PEM / OpenBao Transit ES256), JWKS, and RFC 8693 token exchange. |
| `crates/daimyo-authz` | Cedar schema, non-overridable baseline policy, and org policy evaluator. |
| `crates/daimyo-config` | Kubernetes CRD controller and immutable agent revision compiler. |
| `crates/daimyo-events` | NATS JetStream publisher/consumer and CloudEvents stream subscriptions. |
| `crates/daimyo-archive` | S3 task archival, zstd JSONL storage, fingerprinting, and offline evaluation comparison. |
| `crates/daimyo-conformance` | Black-box agent contract conformance suite and signed attestations. |
| `crates/daimyo-a2a` | A2A `0.3.0` JSON-RPC client and server types. |
| `crates/daimyo-supervise` | Panic-isolating loop supervisor with exponential backoff for server subsystems. |
| `crates/daimyo-telemetry` | Structured JSON logging and OpenTelemetry OTLP/HTTP span export. |
| `harness/` | Built-in harness images (`claude-code`, `omp`, `strands`, `workflow-runner`). |
| `sdk/` | Python (`sdk/python`) and TypeScript (`sdk/typescript`) agent SDKs. |
| `skills/` | Built-in agent skills (`daimyo-recall` SQL recipes & progressive recall discipline). |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS, Molecule StatefulSet). |

</details>

## Further reading

- Core design specification: [`docs/specs/2026-10-06-daimyo-v1-design.md`](docs/specs/2026-10-06-daimyo-v1-design.md)
- Swarms, keyed sessions, and durable alarms (SPEC-0005): [`docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md`](docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md)
- Molecule Wasm runtime: [`docs/specs/2026-10-25-molecule-runtime-design.md`](docs/specs/2026-10-25-molecule-runtime-design.md) and [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)
- Automatic memory & attachable stores: [`docs/specs/2026-11-23-automatic-memory-design.md`](docs/specs/2026-11-23-automatic-memory-design.md) and [`docs/specs/2026-11-28-memory-attachments-design.md`](docs/specs/2026-11-28-memory-attachments-design.md)
- Conformance kit and attestations: [`docs/ops/conformance-kit.md`](docs/ops/conformance-kit.md)
- Upgrades and migrations: [`docs/ops/upgrades.md`](docs/ops/upgrades.md)

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
