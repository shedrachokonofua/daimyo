# Daimyo

**A self-hosted, multi-tenant control plane for running AI agents on Kubernetes — isolated in Kata microVMs or WebAssembly sandboxes, with zero credentials inside the agent, over REST, MCP, and A2A.**

Declare an agent once as a Kubernetes resource (or through the API): what runtime it uses, what operations it serves, and what it may reach. Daimyo compiles it into an immutable revision and runs it as one-shot tasks, hibernating keyed sessions with live steering and durable alarms, budget-capped multi-agent swarms, or hybrid workflows with human approval gates. Every run executes with no secrets inside its sandbox, attaches versioned memory stores with automatic dreaming and SQL-queryable execution recall, and records every state change and Cedar policy decision in a hash-chained audit log.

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

And you call it from the CLI, the REST API, MCP, or A2A:

```bash
echo '{"prompt":"Check PR #42"}' > input.json
daimyoctl run acme/backend/reviewer.review -f input.json --follow

# Or attach to a durable, hibernating session by logical key
daimyoctl chat acme/backend/reviewer.review --key pr:42
```

> **Status:** early (0.1, API group `v1alpha1`). Resource schemas and APIs may still change.

## What it does

- **Lets you choose each agent's sandbox.** Set `harness.kind` to give an agent its own Kata microVM with a full Linux environment, or to run it as a WebAssembly component on a shared [Molecule](https://github.com/shedrachokonofua/molecule) pool (~0.39 MiB idle memory, millisecond starts). Callers and tool policies are the same either way, though Molecule supports a narrower set of grants (see [Where an agent runs](#where-an-agent-runs)).
- **Keeps credentials out of agents.** Model keys, Git tokens, MCP secrets, HTTP and OAuth2 credentials, S3 access, and Kubernetes ServiceAccounts never enter the agent's container or memory. The agent talks to a local proxy, and the proxy attaches the real credential. A prompt-injected agent can't leak a key it never had.
- **Runs one-shot tasks, keyed sessions, and bounded swarms.** Tasks run at most once with deadlines and USD budgets. Sessions can be addressed by stable key (`pr:42`, `incident:talos-psi`), steered live mid-turn, archived to S3 while idle, and woken later by triggers or self-scheduled durable alarms. Swarms coordinate multiple specialist sessions under one spend ceiling, TTL, hop cap, peer message log, and self-healing work ledger.
- **Pairs autonomous work with deterministic control.** Workflows mix agent turns and parallel swarms with 0-LLM HTTP/MCP calls, cron schedules, HMAC webhooks, keyed and batched triggers, CEL branches, and human approvals. Tool policy rules decide `allow`, `ask`, or `deny` for every call, pausing `ask` calls until a person approves them.
- **Gives agents mounted memory and SQL-queryable recall.** Attach versioned Markdown stores directly into `/memory/<store>` with explicit ownership and background upkeep. Search past turns and tool calls progressively, or query them directly with read-only PostgreSQL SQL (full-text, trigram, and vector search) with secrets scrubbed automatically.
- **Separates orgs and enforces trust boundaries.** Each org gets its own Kubernetes namespaces, PostgreSQL row-level security, NATS account, OIDC issuer, and Cedar authorization policies. Agents handling untrusted input can be marked `trust: external`, and every swarm event carries a verified author kind.
- **Speaks standard protocols.** REST with SSE (OpenAPI 3.1), a stateless MCP `2026-07-28` server (with Tasks and Events/Webhooks), and A2A `0.3.0`.
- **Leaves a trail you can verify.** Every state change and authorization decision goes into a per-org hash-chained audit log. Completed tasks are fingerprinted and archived to S3 for offline evaluation.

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
    ENG["engine role<br/>tasks, sessions, swarms, workflows,<br/>alarms, approvals, recall, triggers"]
    CTL["controller + outbox<br/>CRDs → immutable revisions, JetStream publisher"]
    PG[("PostgreSQL 17<br/>(RLS per org, pg_trgm, pgvector)")]
    NATS[("NATS JetStream<br/>(account per org)")]
  end

  subgraph EXEC["Execution planes"]
    KATA["&lt;org&gt;-tasks (Kata VM pods)<br/>daimyo-sidecar + agent"]
    SBX["&lt;org&gt;-tasks (Kata VM pods)<br/>ephemeral sandboxes"]
    MOL["daimyo-molecule<br/>Wasmtime runner pool"]
  end

  S3[("S3<br/>snapshots, zstd archives, files, bundles, audit")]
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

- **Kubernetes custom resources** (or API-managed writes) hold declared configuration. The controller compiles them into immutable, content-fingerprinted revisions.
- **PostgreSQL 17** owns everything transactional: tasks, keyed sessions, swarms, work items, alarms, quotas, budgets, leases, approvals, recall indices, MCP tasks/webhooks, and the audit log, all behind row-level security.
- **NATS JetStream** carries CloudEvents 1.0 streams (`ext`, `tasks`, `swarms`, `workflows`) for live tailing, triggers, and event waits.
- **S3** stores covering cold-session snapshots, zstd-compressed task archives, artifacts, S3-backed `ConfigBundle` versions, and org files.

`daimyo-server` is one binary with four roles (`api`, `engine`, `controller`, `outbox`). Run them together in one deployment or split them; singleton loops coordinate through PostgreSQL advisory locks.

## Running agents

### Where an agent runs

You choose the isolation per agent. Every option uses the same `Agent` resource, tool policies, and audit trail.

| Runtime | Isolation | Good for |
| --- | --- | --- |
| **`molecule`** ([Molecule](https://github.com/shedrachokonofua/molecule) pool) | A fresh WebAssembly instance per run and per command inside a shared `daimyo-molecule` runner (no guest sockets) | Many lightweight agents: triage, research, MCP orchestration, swarm specialists (~0.39 MiB idle memory, millisecond starts) |
| **`claude-code`**, **`omp`**, **`strands`** | A dedicated Kata microVM pod (harness + `daimyo-sidecar` + static Nix) | Native toolchains, Docker or Nix builds, browser automation, a full Linux userland |
| **Your own image** | A dedicated Kata microVM pod speaking A2A `0.3.0` on `:8080` | Any agent framework, pinned by digest and checked with `daimyoctl conformance` |
| **`SandboxClass`** | A dedicated Kata microVM pod with a TTL, reaped automatically | On-demand dev environments for agents or people (`create`, streaming `exec`, tar `cp`) |

**Molecule capabilities and limits:**
- Supports `model` (including `fallbackModels`), `git`, `http`, `mcp`, and prefix-scoped `s3` grants (via virtual `AWS_ENDPOINT_URL=http://s3.daimyo.internal` with SigV4 re-signing), multimodal image `read_file`, bundled WASI P2 `everystate.wasm` (TLA+ checker), live mid-turn steering, built-in `daimyo` MCP tools (`memory_*`, `recall_*`, `swarm_*`, `session_alarm_*`, `upload_artifact`, delegation), and `durability.onLost: resume` with S3 workspace checkpoints and MCP replay protection.
- The compiler refuses `kubernetes` or `tunnel` grants, read-write mounts, sandboxes, web tools, or `harness.image` on Molecule agents (`HarnessUnsupported`). Within those limits, changing `harness.kind` moves an agent between Wasm and Kata without changing how callers reach it.

### Resources

Configuration lives in `daimyo.shdr.ch/v1alpha1` CRDs generated from `crates/daimyo-types` (`daimyo-server crds`) and shipped in [`deploy/helm/daimyo/crds/`](deploy/helm/daimyo/crds/). Agents, Projects, Workflows, Schedules, and S3-backed ConfigBundles can also be created and updated directly through REST, MCP, and `daimyoctl`. More examples are in [`deploy/examples/`](deploy/examples/).

| Kind | Purpose |
| --- | --- |
| `Org` | Tenant boundary: namespaces, OIDC issuers, quotas, monthly budget, S3 bucket, OpenBao path, git identity, LLM gateway team, external-agent host allowlist. |
| `Project` | Logical grouping and default scoping inside an org. |
| `Agent` | Harness or image spec, JSON Schema operations, `trust` boundary, grants, tool policies, sessions, memory mounts, triggers, endpoints. |
| `ConfigBundle` | Versioned prompts, skills (`SKILL.md`), and config files (inline or S3-backed) pinned into each compiled agent revision. |
| `SandboxClass` | Fixed image digest or `imageRepository` prefix, CPU/memory/workspace limits, and default/max TTLs. |
| `Workflow` | Multi-step orchestration: `agent`, `swarm`, 0-LLM `call`, `approval`, `waitEvent`, `timer`, CEL `condition`, `parallel`/`map`, loops, sub-workflows. |
| `Schedule` | 5-field cron triggers (IANA timezone, DST-safe slot resolution, overlap policy) launching agent tasks or workflow runs. |
| `Policy` | Org-scoped Cedar authorization policies layered atop the compiled baseline (`crates/daimyo-authz/baseline.cedar`). |

## Tasks, sessions, swarms, and workflows

- **Tasks** run at most once with JSON Schema validation, deadlines, cancellation, quotas, per-task `costUsd` spend tracking, and a crash-recovery journal.
- **Sessions** are stateful multi-turn actors backed by PostgreSQL and S3. Address them by ID or by logical key (`(org, project, agent, owner, key)`), steer running turns live through a durable outbox, `fork`, `rewind`, or `upgrade` them, let them cool to S3 when idle, and let owners or agents schedule durable `session_alarm` wake-ups that survive restarts.
- **Swarms** are runtime, project-scoped groups of member sessions sharing one USD spend ceiling (with tail-safe per-turn reservations), one TTL, one causal hop cap, one concurrency cap, one resumable SSE stream, and one atomic `:close`. Members communicate through an addressed message log with verified authorship and coordinate over an optimistic CAS work-item ledger (`swarm_items`) with DAG blockers, auto-unblock wakes, and expiring leases.
- **Workflows, schedules, and triggers** chain agent turns, bounded `swarm` steps, deterministic 0-LLM HTTP/MCP `call` steps (supporting OpenBao secrets and OAuth2 client credentials), human approval forms, event waits, timers, CEL branches, `parallel`/`map`, loops, and sub-workflows. Inbound webhooks verify parameterized HMAC signatures, and triggers support keyed overlap, cooldown, and event batching — routing cleanly into tasks, keyed sessions, or swarms.

```yaml
# Example: a deterministic workflow wrapping a parallel swarm and a human approval gate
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
  - id: approve-fix
    approval:
      title: '"Approve remediation: " + steps.investigate.output.lastOwnerMessage'
      assignees: ["group:oncall"]
      form: { type: object, properties: { notes: { type: string } } }
      decisions: [approve, reject]
  - id: file-ticket
    condition: 'steps.approve-fix.output.decision == "approve"'
    then:
      - id: create-issue
        call: # 0-LLM HTTP call using a Workflow grant
          grant: tracker
          method: POST
          path: '"/v1/issues"'
          body: '{"title": input.alertName, "summary": sanitize_markdown(steps.investigate.output.lastOwnerMessage)}'
```

## Memory and recall

- **Attachable memory stores:** Memory stores are versioned Markdown stores with explicit optional ownership (personal stores vs. shared team handbooks). Callers and specs attach them per task, session, or swarm member with `read` or `write` access and optional per-attachment instructions. Attached stores mount at `/memory/<store>` in both Kata pods and Molecule sandboxes, support optimistic CAS patching (`memory_patch` with `expectedVersion`) and version restore, and never leak into delegated `spec.calls` unless opted in.
- **Automatic observation and dreaming:** Mounting a store gives it background upkeep with nothing extra to schedule. Once recent conversations go quiet, an **observer** writes same-day takeaways into the store's journal. Once a day (in the store's configured timezone), a **dreamer** consolidates the store's documents and attached conversations into a candidate version set, a **checker** validates the proposal, and the engine applies it — recording every version written so any dream can be reverted. Stores can customize consolidation with `upkeep.instructions`, and on-demand dreams (`daimyoctl memory dream` or MCP `memory_dream`) can be reviewed and approved or denied before touching the store.
- **Execution recall:** Every completed turn and structured tool call/result is scrubbed of secrets, protected by origin, and indexed in PostgreSQL. Agents inspect history progressively (`recall_list` → `recall_read` → `recall_search`) or run `recall_query` — a `sqlparser`-validated read-only PostgreSQL `SELECT` over their authorized `conversations`, `turns`, and `tool_calls` tables combining GIN full-text search, `pg_trgm` fuzzy/ID matching, `pgvector` semantic similarity, joins, and window functions:

```sql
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

Recalled tool outputs are wrapped in `<untrusted_tool_result>` envelopes, and workload recall stays scoped to owned stores so shared handbooks never cross-link users' histories. Org file storage also provides prefix-scoped S3 storage with presigned upload/download and `/workspace/inputs` staging.

## Security model

### No credentials in the agent

In a Kata pod, **`daimyo-sidecar`** listens on loopback only. The agent sends requests to the sidecar, and the sidecar checks the grant, attaches the real credential, and forwards the request. On the Wasm pool, **`daimyo-molecule`** enforces the grants it supports and the same tool policies in the host runtime, and the guest has no sockets at all.

<details>
<summary><strong>Sidecar ports and the grant each one serves</strong></summary>

| Sidecar loopback port | Grant / role |
| --- | --- |
| `127.0.0.1:15000` | Sidecar readiness (`/readyz`), input delivery, and durable journal position. |
| `127.0.0.1:15001` | **Model proxy** (`model` grant) — virtual keys & per-task / per-swarm USD budget enforcement. |
| `127.0.0.1:15002` | **Git proxy** (`git` grant) — scoped repo allowlist, read/write separation, org/per-agent bot tokens. |
| `127.0.0.1:15003` | **Daimyo API proxy** — injects the workload's ES256 JWT for delegation, artifacts, sandboxes, swarms, and alarms. |
| `127.0.0.1:15004` | **HTTP proxy** (`http` grant) — OpenBao secret headers, OAuth2 client credentials, or audience-scoped task tokens. |
| `127.0.0.1:15006` | **MCP proxy** (`mcp` grant + built-in `daimyo` MCP) — filters `tools/list`, enforces glob allowlists & `allow`/`ask`/`deny` policies, parks `ask` calls on approvals. |
| `127.0.0.1:15007` | **S3 proxy** (`s3` grant) — prefix-scoped org bucket access with placeholder guest credentials. |
| `127.0.0.1:15008` | **Tool-decision hook** — evaluates built-in harness tool calls against agent policy rules. |
| `127.0.0.1:15009` | **Kubernetes API proxy** (`kubernetes` grant) — Secret-bound ServiceAccount forwarding. |

A `tunnel` grant also lets the sidecar dial outbound workload tunnels on any port except the reserved platform ports (`15000`–`15009`, `8080`).

</details>

### Trust boundaries, identity, authorization, and audit

- **Trust boundaries:** Agents that touch untrusted external content can be marked `trust: external` (with allowed hosts set on `Org.spec.externalAgents`). External agents cannot attach org memory, cannot call peer swarm tools directly (their final output auto-posts to a configured `replyTo` alias), and cannot self-schedule alarms. Cross-member swarm messages, work-item wakes, alarms, and recalled tool outputs are framed in explicit untrusted XML envelopes, and every swarm event carries a server-stamped `authorKind` (`user`, `service`, `member`, or `engine`) so triggers can gate privileged actions on `event.data.authorKind == "user"`.
- **Identity:** People and services sign in through the OIDC issuers an org configures. Each workload gets its own ES256-signed JWT from Daimyo's per-org issuer (`/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json`, and RFC 8693 token exchange at `/orgs/{org}/token`). Signing keys are local PEM files or OpenBao Transit.
- **Authorization:** Every REST, A2A, MCP, sandbox, swarm, and alarm action is checked with Cedar against [`schema.cedarschema`](crates/daimyo-authz/schema.cedarschema), a baseline orgs cannot override ([`baseline.cedar`](crates/daimyo-authz/baseline.cedar)), and the org's own `Policy` resources.
- **Audit:** The per-org log is hash-chained, exported daily to S3, and checked with `daimyoctl audit verify`. `daimyoctl eval compare` compares archived task runs offline.

## Protocols

### MCP `2026-07-28` (`POST /mcp`)

A stateless Streamable HTTP server. Any `daimyo-server` replica can answer any request, so no sticky sessions are needed. OAuth protected-resource metadata (RFC 9728) is at `/.well-known/oauth-protected-resource`.

| Capability | Details |
| --- | --- |
| **Control-plane toolset** | Agents, projects, tasks, sessions (`create`/`send`/`list`/`warm`/`rewind`/`fork`/`close`/`events_tail`), swarms (`swarm_create`/`get`/`post`/`read`/`items`/`close`), workflows, scripts, approvals, sandboxes, schedules, files, memory stores (`memory_read`/`write`/`patch`/`search`/`dream`), and recall (`recall_list`/`read`/`query`/`search`) — all Cedar-authorized. |
| **Built-in workload MCP** | Exposed inside sandboxes by `daimyo-sidecar` and `daimyo-molecule` (`memory_*`, `recall_*`, `swarm_*`, `session_alarm_*`, `upload_artifact`, delegation), scoped to the workload's grants and trust level. |
| **Unbuffered SSE & progress** | `sandbox_exec` and blocking `session_send(wait=true)` stream live `notifications/progress` frames and cancel cleanly on disconnect. |
| **MCP Tasks (SEP-2663)** | Clients advertising `io.modelcontextprotocol/tasks` receive Postgres-backed task handles; pending tool/workflow approvals surface as `input_required` elicitations resolved statelessly via `tasks/update`. |
| **MCP Events (SEP-3415)** | Catalog of `task.events`, `session.events`, `workflow.events`, and `approval.events` with portable cursors across Poll, SSE Stream, and verified Webhooks (Standard Webhooks `v1,` HMAC-SHA256 dual-sign rotation and DNS/IP SSRF protection). |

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

# Run one task, or hold a conversation on a keyed session with a wake-up alarm
daimyoctl run acme/backend/reviewer.review -f input.json --follow
daimyoctl chat acme/backend/reviewer.review --key pr:42
daimyoctl sessions ls --state open --key pr:42
daimyoctl sessions alarms set "$SESSION_ID" --delay-seconds 900 --message "Recheck CI status"

# Spin up a bounded swarm, post work, inspect items, and stream live events
SWARM=$(daimyoctl swarms create --project backend --key incident:42 \
  --budget-usd 5 --ttl 2h \
  --member logs.chat:logs --member verifier.chat:verifier:warm -o json | jq -r .id)
daimyoctl swarms post "$SWARM" --to logs --body "Investigate elevated 5xx on checkout"
daimyoctl swarms items "$SWARM"
daimyoctl swarms events "$SWARM" --follow
daimyoctl swarms close "$SWARM"

# Start a throwaway sandbox from a SandboxClass named shell
SB=$(daimyoctl sandbox create --class shell --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- bash -c 'uname -a && pwd'
daimyoctl sandbox rm "$SB"

# List pending approvals, browse or dream a memory store, verify the audit chain, attest an image
daimyoctl approvals ls
daimyoctl memory ls engineering
daimyoctl memory dream engineering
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
| `bins/daimyo-sidecar` | In-pod zero-credential loopback proxy (`15000`–`15009`), built-in MCP server, tool policy gate, and durable journal writer. |
| `bins/daimyo-molecule` | Wasmtime runner host executing `kind: molecule` Wasm agents on a shared high-density pool. |
| `bins/daimyoctl` | Operator and developer CLI + agent conformance attestation runner. |
| `crates/daimyo-types` | Shared IDs, CRDs, agent contract v1, swarm/session/alarm models, CloudEvents, and RFC 9457 `Problem` types. |
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), migrations, RLS enforcement, advisory locks, outbox, recall indices, MCP subscriptions. |
| `crates/daimyo-api` | Axum REST/SSE router, OpenAPI 3.1 generator, A2A facade, and MCP `2026-07-28` server. |
| `crates/daimyo-engine` | Task, session, and swarm state machines, admission, budgets, quotas, durable steering/recovery, memory upkeep, and SQL recall. |
| `crates/daimyo-workflow` | Workflow runner (`agent`, `swarm`, `call`, `approval`, `waitEvent`, `timer`), triggers, alarms, schedules, and script execution. |
| `crates/daimyo-workload` | Shared workload grant contracts, built-in MCP tool handlers, and sidecar/molecule wire helpers. |
| `crates/daimyo-expr` | CEL expression compilation and evaluation (`sha256()`, `slug()`, `sanitize_markdown()`) for workflows and triggers. |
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
| `skills/` | Built-in agent skills (`daimyo-recall` SQL recipes & recall discipline). |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS, Molecule StatefulSet). |

</details>

## Further reading

- Design specification: [`docs/specs/2026-10-06-daimyo-v1-design.md`](docs/specs/2026-10-06-daimyo-v1-design.md)
- Swarms, keyed sessions, and durable alarms: [`docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md`](docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md)
- Molecule runtime: [`docs/specs/2026-10-25-molecule-runtime-design.md`](docs/specs/2026-10-25-molecule-runtime-design.md) and [`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)
- Automatic memory and attachable stores: [`docs/specs/2026-11-23-automatic-memory-design.md`](docs/specs/2026-11-23-automatic-memory-design.md) and [`docs/specs/2026-11-28-memory-attachments-design.md`](docs/specs/2026-11-28-memory-attachments-design.md)
- Conformance kit and attestations: [`docs/ops/conformance-kit.md`](docs/ops/conformance-kit.md)
- Upgrades and migrations: [`docs/ops/upgrades.md`](docs/ops/upgrades.md)

## License

Dual-licensed under either of:

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT License ([LICENSE-MIT](LICENSE-MIT))

at your option.
