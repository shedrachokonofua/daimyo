---
id: SPEC-0001
status: review
created: 2026-10-06
updated: 2026-10-06
---

# Daimyo v1 — Design

## 1. Summary

A self-hosted agent control plane that runs agents for every organization hosted on aether (Seven30, Attaining, personal projects) and, from v2, the agent-driven tier of their products. It is the layer AWS sells as Bedrock AgentCore: a registry, isolated execution, per-task identity and credentials, workflows with human steps, events, and an archive of every task. It is designed to be open-sourced.

v1 runs on Kubernetes with Kata pods, stores declarative configuration as CRDs, runtime state in PostgreSQL, and events in NATS JetStream. Agents are any container that implements a small A2A-based contract. v1 is done when **Marrow** (product-kit author) and **Siege** (bug and vulnerability agent) run on it in production, including a workflow with a human approval step.

## 2. Goals and non-goals

### v1 goals

1. Task any containerized agent, of any framework, behind one contract (§13), one Kata VM per task.
2. Multi-tenant from day one: org → project → agent, with org isolation enforced in at least two independent layers.
3. OIDC everywhere: humans and services authenticate with OIDC; every task gets its own signed workload identity; no static secrets.
4. No credential ever enters an agent container: per-task grants are held by a localhost sidecar that the agent calls.
5. Durable, crash-safe task lifecycle with deadlines, budgets, quotas, and no silent loss of state or events.
6. Workflows across agents and people: agent steps, approvals, event waits, timers, CEL conditions, parallel/map, loops, sub-workflows.
7. Sandboxes as a service, owned by a task (Siege) or by an external principal (Colony, later).
8. Event-native: every state change is a CloudEvent on JetStream; triggers start tasks and workflows from events and webhooks.
9. Every task archived and fingerprinted so results are reproducible and comparable.
10. Interfaces: REST + SSE, A2A, MCP, and `daimyoctl`.
11. Sessions: hold a multi-turn conversation with an instance of an agent that keeps its state between messages and across restarts (§11a).

### v1 non-goals

Listed with their target version in §23. Most important: no Substrate backend, no network isolation or egress allowlists built into Daimyo, no product event bridge, no delegated OAuth or consent portal, no web console, no Slack, no machines (§11b).

## 3. Context and constraints

| Fact | Source |
|---|---|
| aether runs Talos Kubernetes, upgrading to 1.37 (2026-10-06) | operator; `aether/tofu/home/talos_cluster.tf:45` (1.35.0 before upgrade) |
| RuntimeClass `kata` exists, amd64 nodes only | `aether/tofu/home/kubernetes/runtime_classes.tf:9-19` |
| Colony already runs Kata sandboxes in namespace `colony-sandboxes`, tier `sandbox` | `aether/tofu/home/kubernetes/namespace_contracts.tf:261-267`, `colony/packages/sandbox-k8s/src/contract.ts` |
| Namespace tiers: `agent` (standing credentials, FQDN-allowlisted egress), `sandbox` (never standing credentials, Kata required, deny-all + DNS + declared endpoints), `guest`, `platform` | `aether/docs/namespace-strategy.md:40-43` |
| Host namespaces deployed by an org's repo via the GitLab Agent is an existing pattern (Attaining) | `aether/tofu/home/openbao_attaining.tf:4-17` |
| Seven30 runs inside vcluster OSS 0.35.1; custom resources do not sync to the host; vcluster pods may reach SNI-allowlisted hosts on the LAN Caddy | `aether/tofu/home/kubernetes/vcluster.tf`, `vcluster_network_policy.tf:80-101` |
| Available platform services: LiteLLM (models, virtual keys, MCP gateway), Keycloak (`auth.shdr.ch`, realm `seven30`), OpenBao, CNPG PostgreSQL, S3-compatible storage, OTel collector + Grafana, GitLab | aether repo, `seven30/infra` |
| No existing open-source agent control plane fits these constraints | `marrow/docs/research/0002-open-source-agent-control-planes.md` |
| Plain Kata pods are the lightest Kata-backed primitive and work everywhere we need them | `marrow/docs/research/0001-lightweight-kata-sandboxes.md` |

## 4. Decisions

| # | Decision | Rationale |
|---|---|---|
| D1 | Build our own control plane; adopt infrastructure underneath | No OSS control plane fits (RESEARCH-0002); building the agent layer unlocks product-tier features we need (§23) |
| D2 | Rust for the control plane | Operator preference; mature crates for every concern (§19) |
| D3 | CRDs for configuration, PostgreSQL for runtime state, JetStream for events | etcd is wrong for high-churn runtime state; transactional invariants (budgets, leases) need SQL; events need replay. kagent v1 and Colony converged on the same split |
| D4 | Kata pods are the only runtime backend in v1 | Proven on aether; Substrate is alpha and needs host components. The launcher keeps a backend trait so Substrate can be added later without changing agents |
| D5 | No network isolation built into Daimyo in v1 | Not needed for v1 tenants; credential safety comes from D6, not from egress control. Task namespaces still inherit aether's `sandbox` tier policy (§18) |
| D6 | Per-task credentials live only in a localhost sidecar | A hijacked agent can call anywhere but has nothing to send. No TLS interception or CA distribution needed |
| D7 | The agent contract is A2A 0.3.0 over HTTP (JSON-RPC binding) | Widest support today: Strands, Agno, LiteLLM default. Pinned per contract version |
| D8 | Agents run their loop inside their own pod; external loops use the Sandbox service | Colony keeps its in-process loop and uses sandboxes; Marrow and Siege run inside their pods |
| D9 | Workflows ship in v1 with the full step set | Cross-agent pipelines and human approvals are core to every tenant |
| D10 | CEL for all expressions (filters, conditions, input mapping) | Same language Kubernetes uses; safe, non-Turing-complete, mature Rust implementation |
| D11 | Cedar for authorization | Shared with Palisade; official Rust crate |
| D12 | Daimyo is an OIDC issuer for task identities, one issuer per org | Lets any OIDC-trusting system (OpenBao, clouds, other services) federate on tasks without stored credentials |
| D13 | CloudEvents 1.0 is the only event envelope | Same shape on JetStream, SSE, and webhooks |
| D14 | Tasks execute at most once; retries belong to workflow steps | Re-running an agent spends money twice and can duplicate side effects |
| D15 | Daimyo runs on the aether host, not in a vcluster | It serves several orgs; it needs pod and exec rights in task namespaces |
| D16 | Dedicated NATS cluster for Daimyo, one NATS account per org | Hard subject isolation between orgs; product NATS bridging is v2 |
| D17 | Singleton loops (controllers, timers, outbox) are gated by PostgreSQL advisory locks | One coordination mechanism; no extra leader-election dependency |
| D18 | Sessions ship in v1 as warm instances with durable state (§11a): a VM while the conversation is active, a stored workspace + checkpoint + transcript while idle | Talking to a running agent is a v1 requirement; holding VMs and credentials for idle conversations is not acceptable |
| D19 | Operator surfaces in v1 are `daimyoctl`, MCP, and Grafana | A console is v2 |

## 5. Architecture

```mermaid
flowchart TB
  subgraph Callers
    H[Humans: daimyoctl, MCP clients]
    M[Services: Kestra, CI, Foundry, ivy]
    W[Webhooks: GitLab, product CI]
  end
  subgraph CS[daimyo-system namespace]
    API[daimyo-server: api role<br/>REST+SSE, A2A, MCP, webhooks, OIDC discovery]
    ENG[daimyo-server: engine role<br/>tasks, workflows, approvals, timers, outbox, triggers]
    CTL[daimyo-server: controller role<br/>CRDs to revisions]
    PG[(PostgreSQL, CNPG)]
    NATS[(NATS JetStream<br/>account per org)]
  end
  subgraph TASKS["&lt;org&gt;-tasks namespaces (tier sandbox, kata)"]
    RP[Task pod: daimyo-sidecar + agent]
    SP[Sandbox pods]
  end
  S3[(S3: archive, artifacts, audit export)]
  EXT[LiteLLM, GitLab, OpenBao, Keycloak]
  H & M & W --> API
  API --> ENG
  ENG <--> PG
  CTL <--> PG
  ENG --> NATS
  NATS --> ENG
  ENG -->|create, exec, delete| RP
  ENG -->|create, exec, delete| SP
  RP -->|sidecar: model, git, http, Daimyo API| EXT
  RP -->|sidecar: Daimyo API with task JWT| API
  ENG --> S3
  ENG --> EXT
```

### Components

`daimyo-server` is one binary; each replica runs the `api` role and competes for the singleton loops of the `engine` and `controller` roles (D17). Modules communicate through traits and the database, so roles can be split into separate deployments later without code changes.

| Module | Responsibility |
|---|---|
| **API** | Authenticates every request (§7), authorizes with Cedar, validates input, translates REST, A2A, MCP, and webhook calls into engine commands. Serves SSE from JetStream. Stateless. |
| **Config controller** | Watches CRDs (§6.1), validates them, compiles each `Agent` + `ConfigBundle` into an immutable **revision**, publishes status conditions, resolves endpoints. |
| **Task engine** | Owns task state machines (§8): admission, launch, streaming, completion, cancellation, deadlines, adoption after crashes. |
| **Workflow engine** | Owns workflow runs, steps, approvals, durable timers, and event waits (§11). |
| **Trigger consumer** | Consumes trigger streams, evaluates `Agent` and `Workflow` triggers, starts tasks idempotently (§12). |
| **Outbox publisher** | Moves committed events from the `outbox` table to JetStream with deduplication. |
| **Launcher** | Backend trait `start / stream / cancel / finish`; v1 implementation `KataPodBackend` (§8.3). `RoutedBackend` sends `harness.kind: molecule` launches to the molecule runner pool instead (`MoleculeBackend`, SPEC-0003). |
| **Broker** | Mints, delivers, and revokes per-task grants (§9). |
| **Sandbox service** | Creates, executes in, transfers files to, and deletes sandbox pods (§10). |
| **Identity** | Validates inbound tokens, issues task tokens, serves per-org OIDC discovery and JWKS (§7). |
| **Archive** | Writes each task's record to S3 and indexes it (§15). |
| **daimyo-sidecar** | Separate binary injected into every task pod; holds the task's grants and proxies to them (§9.2). |

## 6. Tenancy and resource model

### 6.1 Configuration: CRDs (`daimyo.shdr.ch/v1alpha1`)

Org configuration lives in the host config namespace named by `Org.spec.namespaces.config` (normally `org-<org>`), applied by each org's own repositories through the GitLab Agent with `ci_access` scoped to that namespace, or written through the API for API-managed `Project` and `Agent` resources below. `Org` is cluster-scoped and applied by the platform operator.

| Kind | Scope | Purpose |
|---|---|---|
| `Org` | cluster | Trusted OIDC issuers and claim mappings, quotas, budget, task and config namespaces, NATS account, S3 bucket, OpenBao path, token-exchange rules (§7.6) |
| `Project` | `org-<org>` | A product or internal system; quotas and budget within the org |
| `Agent` | `org-<org>` | Operations, image, contract version, resources, lifecycle limits, grants, sandbox classes it may request, agents it may call, triggers, endpoints, memory stores (§11c.3), mounted claims (§11c.4) |
| `ConfigBundle` | `org-<org>` | Versioned runtime configuration for an agent (prompts, model aliases, tool descriptions, limits) |
| `SandboxClass` | `org-<org>` | Sandbox image, resources, default and maximum TTL |
| `Policy` | `org-<org>` | Cedar policy text applied to the org or one project |
| `Workflow` | `org-<org>` | A workflow graph, its input schema, and triggers (§11) |

**Served orgs and deletion.** An org-scoped CR is mirrored only when its `Org` exists and carries this install's instance label (§18.1); otherwise it is `Ready=False` with reason `OrgNotServed` and nothing is written. The controller holds the finalizer `daimyo.shdr.ch/org` on every `Org` it serves. Deleting an `Org` without the annotation `daimyo.shdr.ch/confirm-delete: "<org name>"` leaves it `Terminating` with `Ready=False` and reason `DeleteBlocked`, whose message names the annotation; the org's store rows stay and the org keeps serving. With the annotation the finalizer is removed, the delete completes, and the org's store rows are removed as on any delete. The finalizer is in `metadata.finalizers`: an applied manifest that omits that field leaves it in place.

#### API-managed ownership

Project creation/deletion and Agent creation/update/deletion through REST use the existing org authentication and Cedar authorization, and write CRs only in `Org.spec.namespaces.config`. The server sets `daimyo.shdr.ch/managed-by: api` and `daimyo.shdr.ch/instance: <controller.instance>` and uses field manager `daimyo-api`. These labels are server-owned, not supplied in the Agent spec body. The API refuses updates or deletes of existing resources not owned by the API; it never adopts GitOps-managed CRs. GitOps remains the configuration path for all other kinds.

The controller derives the org from the canonical `org-<org>` config namespace. Before any CR access, the API verifies that `Org.spec.namespaces.config` matches that namespace for the authenticated org and rejects noncanonical or cross-org mappings, so it cannot accept resources the controller will never compile or write into another tenant's namespace.

Agent `PUT` supplies the complete existing camelCase `AgentSpec`; `PATCH` applies RFC 7396 JSON Merge Patch to the existing spec. Both flow through the same controller compilation and revision validation as GitOps changes. Accepted writes return `202`, not a promise that compilation succeeded: Agent PUT/PATCH return the same `AgentView` as GET, and callers poll GET for revisions/readiness; Agent DELETE returns an `AgentView` snapshot, while Project DELETE returns `{deleted: true}`. Image digest and attestation requirements are unchanged.

`Org.spec.litellm.team` names the LiteLLM team every model key minted for the org's workloads joins (§9.1); the team's model list, kept at the gateway outside Daimyo, bounds what those keys can reach. Absent, keys join no team. The field is not read by the grant guardrails below. The current `OrgSpec` has no dedicated model allowlist field. Model grant guardrails therefore use the union of `spec.grants[].model.models` from live Agent CRs in the org's config namespace as the fallback allowlist until an authoritative model source is available. An empty union permits no model grants; this is not an unrestricted model catalogue. A requested model grant's `budgetUsd` must be finite, nonnegative, and no greater than `Org.spec.budget.monthlyUsd` when that org limit is set. These checks do not replace controller grant validation or the task admission budget ledger.

Example `Org`:

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Org
metadata: { name: seven30 }
spec:
  issuers:
    - issuer: https://auth.shdr.ch/realms/seven30
      audiences: [daimyo]
      principal: { claim: preferred_username, prefix: "user:" }
      groups: { claim: groups }
    - issuer: https://gitlab.home.shdr.ch
      audiences: [daimyo]
      principal: { claim: project_path, prefix: "ci:" }
      # Shared issuers are scoped per org: every entry must match, where `*`
      # and `?` are wildcards. seven30's GitLab issuer only accepts tokens
      # from its own namespace.
      requiredClaims: { namespace_path: "seven30*" }
  quotas: { concurrentTasks: 10, concurrentSandboxes: 10 }
  budget: { monthlyUsd: 500 }
  storage: { bucket: daimyo-seven30 }
  secrets: { openbaoPath: orgs/seven30 }
  webhooks:
    - name: gitlab
      verify: { gitlabToken: { secret: orgs/seven30/webhooks/gitlab } }
    - name: ci
      verify: { hmacSha256: { secret: orgs/seven30/webhooks/ci } }
  # Optional (§7.6): a workload token addressed to `from` may be exchanged at
  # the org's token endpoint for one addressed to an audience in `to`. Absent
  # or empty, no token is exchanged.
  tokenExchange:
    - from: meridian
      to: [deskplane, pop]
  # Optional (§9.1): the LiteLLM team every model key minted for this org's
  # workloads joins. Absent, keys join no team.
  litellm: { team: seven30 }
```

Example `Agent`:

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata: { name: marrow, namespace: org-seven30 }
spec:
  project: marrow
  description: Writes and revises product kits in plan-artifacts.
  contract: v1
  image: registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f…
  resources: { cpu: "1", memory: 2Gi, workspace: 4Gi }
  operations:
    - name: shape
      inputSchema: { $ref: "configmap://marrow-schemas/shape.input.json" }
      outputSchema: { $ref: "configmap://marrow-schemas/shape.output.json" }
      deadline: 45m
    - name: revise
      inputSchema: { $ref: "configmap://marrow-schemas/revise.input.json" }
      outputSchema: { $ref: "configmap://marrow-schemas/revise.output.json" }
      deadline: 30m
  config: { bundle: marrow, version: 7 }
  grants:
    - name: models
      model: { models: [marrow-author, marrow-critic], budgetUsd: 5 }
    - name: plan-artifacts
      git: { repo: seven30/plan-artifacts, access: write }
  sandboxes: []
  calls: []
  triggers:
    - subject: daimyo.seven30.ext.gitlab
      filter: 'event.data.object_kind == "push" && event.data.project.path_with_namespace == "seven30/plan-artifacts"'
      operation: revise
      input: '{"commit": event.data.after}'
  endpoints:
    stable: { revision: latest }
```

`spec.resources.workspace` sizes the `/workspace` volume. `spec.resources.cpu` and `.memory` are the agent container's limits; `spec.resources.requests` (optional `cpu` and `memory`) lowers what the scheduler reserves, each request defaulting to its limit, and a request above its limit is refused. Each trigger names a NATS `subject`, a CEL `filter`, the `operation` to run, and a CEL `input` expression. `spec.endpoints` maps endpoint names to revisions; `canary` may carry `weight` (0–100) to split new tasks between two revisions (§15.3). `revision: latest` resolves to the newest `Ready` revision.

`spec.git.author` (`{name, email}`, optional) names the commit author of this agent's pods, over the org's `git.author` and the per-agent GitLab user (§9.1). The launcher sets `GIT_AUTHOR_*` and `GIT_COMMITTER_*` to it on the agent's task and session pods; it changes attribution only, never push authentication, so a `perAgent` org still pushes as the agent's user with its own token. The revision records it (`gitAuthor`), so changing it creates a new revision, and a running pod keeps the author it launched with. The Agent API (`PUT /v1/orgs/{org}/projects/{project}/agents/{agent}`) accepts and stores it like any other spec field.

### 6.2 Revisions

The controller compiles each change to an `Agent` or its referenced `ConfigBundle` version into an immutable revision row: image digest, contract version, resolved schemas, resolved bundle contents, resources, lifecycle limits, grants, permitted sandbox classes and callees, and a content hash. A revision becomes `Ready` after validation (schemas compile, image reference is a digest, grants reference existing secrets, Cedar policies parse). Tasks always pin one revision.

Attestation gating (M5, F3) is a condition of `Ready`, not of compilation. A revision whose image digest and contract have no passing, unrevoked attestation (§13.7) is `Ready=False` with reason `AttestationMissing`. An attestation is revocable: `POST /v1/orgs/{org}/attestations/{id}:revoke` (Cedar `attestation::write`, audited with the revoker and the reason) marks it revoked and keeps its report. Revoking the last passing attestation for a revision's image digest and contract turns those revisions `Ready=False` with reason `AttestationRevoked`; a passing attestation that still stands keeps them ready, and a later passing attestation makes them ready again. A task on an endpoint whose revision is not ready is refused with `409 revision-not-ready`, whose detail names that `Ready` condition's reason. A task view records the endpoint it was admitted on (`endpoint`), the bundle version its revision was compiled from (`configVersion`, `0` without a bundle) and the revision's fingerprint, its content hash (`fingerprint`, §15.1).

### 6.3 Declarative agents (M7)

An `Agent` may omit `image` and declare `spec.harness` instead; the controller compiles it onto a harness image shipped with Daimyo (by digest), or onto its own `harness.image` when it pins one, so a new agent is only a CR applied with `kubectl` or GitOps like any other Daimyo resource:

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Agent
metadata: { name: researcher, namespace: org-personal }
spec:
  project: personal
  harness:
    kind: claude-code          # claude-code | omp | molecule (SPEC-0003)
    model: opus                # model alias resolved by the model grant (LiteLLM)
    systemPrompt: |            # or { configMap: name, key: prompt.md }
      You research topics and write cited reports.
    skills: [deep-research]    # files under skills/ in the referenced ConfigBundle version
    tools: { bash: true, files: true, web: true }   # harness built-ins to enable
    maxTurns: 200
  operations:
    - name: ask                # input {prompt, files?}; output {text, artifacts?}
      deadline: 2h
  grants:
    - name: models
      model: { models: [opus], budgetUsd: 5 }
    - name: web
      mcp: { url: http://web-mcp.example.svc:8000/mcp, tools: [search, fetch] }   # any MCP server; no auth: network policy protects it
  sessions: { enabled: true }
  schedules: []
```

- **Compilation.** The revision records the harness image digest, the rendered harness config (system prompt, skills, agent definitions, enabled tools, model alias, `maxTurns`, the operations with their schemas and templates; the granted MCP servers are the revision's `mcp` grants), and their content hash, so harness agents are versioned, fingerprinted, canaried, and evaluated exactly like image agents. The image for each kind comes from the server config (`[harness.images]`, Helm `config.harness.images`, pinned by digest) unless the agent pins `harness.image` (next bullet); the rendered config is the revision's bundle, `{"harness": {…}}`, mounted at `DAIMYO_CONFIG`. A `systemPrompt` ConfigMap ref is resolved into the text; skill `<name>` is every `files."skills/<name>/…"` entry of the pinned ConfigBundle version (`skills/<name>/SKILL.md` required). An omp agent definition `<name>` is the text of `files."agents/<name>.md"` (see **Agent definitions**). A revision on a built-in harness image runs a platform image, so it is not gated on org attestations; one on `harness.image` is (§13.7). Default operation `ask` exists when `operations` is omitted (input `{prompt, files?}`, output `{text}`); other operations may set `promptTemplate` (CEL producing the prompt from `input`; without one the prompt is `input.prompt`) and `outputSchema` (the harness must finish with a JSON object matching it — natively through Claude Code `--json-schema`, by instruction for omp; invalid output fails the task with `schema`). `contract` (default `v1`), `resources` (default 1 CPU, 2Gi, 2Gi workspace), and `config` are optional. Not `Ready` with `HarnessImageMissing` (no image for the kind and no `harness.image`), `HarnessModelNotGranted` (the model alias is in no model grant), `PromptRefMissing`, or `SkillInvalid`.
- **Agent definitions (omp).** `harness.agents: [<name>, …]` ships omp task-agent definitions with the agent: each name is the file `files."agents/<name>.md"` of the pinned ConfigBundle version (`spec.config`), markdown with omp's agent frontmatter (`name`, `description`, `tools`, `model`, …). Compilation reads each file into the rendered config as `harness.agents: {"<name>": "<markdown>"}`, so editing a definition changes the content hash and creates a new revision. A name that is not a single path segment, a missing file, a non-string entry, or `agents` without a pinned `config` bundle is `AgentDefinitionInvalid` (like `SkillInvalid`); `agents` on any kind but `omp` is `HarnessUnsupported`. The omp driver writes each definition to `$PI_CODING_AGENT_DIR/agents/<name>.md` (omp reads user agents from its agent directory since 18.18.8; 18.14.1 built the path from the home directory, `$HOME/.omp/agent/agents`) and rebuilds that directory on every prepare, so removing a name removes the file. omp lists user agents ahead of its bundled ones and deduplicates by name, so a definition named `scout`, `task`, `reviewer`, … replaces the bundled agent of that name for this harness. A child still obeys the parent's tool policy (**Native child tool policy**, §9.4): its `bash`, `eval`, `read`, `write`, `edit`, `glob`, `grep` and `web_search` calls pass only for groups the parent enabled (`eval` with `bash`), and tools outside those groups (`find`, `ast_grep`, …) are refused, so a definition lists only tools from the parent's groups.
- **Custom harness images.** `harness.image` runs an image built `FROM` the kind's built-in harness image instead of `[harness.images][kind]`, for CLI tools and skills a ConfigBundle cannot carry. It is pinned by `@sha256:` digest exactly like `spec.image` (`ImageNotDigest` otherwise), and the revision is `Ready` only with a passing attestation for that digest and contract, exactly like an image agent; a kind with no configured built-in image compiles when the agent pins one (`HarnessImageMissing` only when neither exists). The image ships skills under `/opt/daimyo/skills/<name>/SKILL.md`; the harness runner installs every one exactly like a bundle skill, and a bundle skill of the same name replaces the image's. The rendered config and its content hash are otherwise unchanged. `daimyoctl conformance --agent <agent.yaml>` renders the same `{"harness": {…}}` offline, so such an agent is conformance-tested and attested like any other (§13.7).
- **Runtime.** The harness image is the TypeScript SDK harness runner (`sdk/typescript/daimyo-agent-sdk/src/harness/`) running the selected CLI through the §13.7 adapters, pointed at the sidecar's model grant with a placeholder key the sidecar replaces (Claude Code: `ANTHROPIC_BASE_URL` = the model port, served by LiteLLM's Anthropic `/v1/messages`; every model slot is the alias), with its MCP config written from `DAIMYO_MCP_SERVERS`, only the declared built-in tool groups enabled (`bash`, `files`, `web`) plus native orchestration tools, and all CLI state (config, skills, transcripts, home, temp) under `/workspace/.daimyo/harness`. Standalone Claude Code tasks use `-p --output-format stream-json`; standalone omp tasks use subscribed `--mode rpc`, one process per task, and close that process after the parent turn and children settle. A session lazily starts one bidirectional CLI on its first turn and reuses it while hot: Claude Code 2.1.123 `-p --input-format stream-json --output-format stream-json --include-partial-messages` and omp 18.22.2 `--mode rpc`. System prompts remain files, not command-line text. Drivers without a bidirectional mode retain one process per turn. Claude's launch-only output schema (or a changed launch-time permission hook) rotates the process with native resume only after live jobs and delivery claims settle; incompatible changes while busy return a conflict. Otherwise hot turns pay no CLI startup.
- **Structured answers.** Claude Code answers a structured operation through its own `--json-schema` check, which sends an answer that does not match back to the model with what is wrong; the model may correct it twice, and at the third rejection the runner stops the CLI and returns the last answer, as it does when the CLI runs out of turns after a rejection, so the engine fails the task with `schema` and not after a loop to `error_max_turns`. Until 2026-11-23 the runner stopped at the first rejection, before the model could act on it: a dream whose answer left one candidate without its `path` failed whole. A CLI that reads the schema only from its prompt (omp) has its parsed answer checked by the runner against the operation's output schema; an answer that does not match gets one repair turn in the same conversation (a fresh process when none is resumable) carrying the validation error, the schema and the answer itself, and the reply to that is the result the engine validates, so a second miss still fails with `schema`. Without it, 13 Cicada review tasks in 14 h (2026-11-04) ended in prose, unescaped quotes or wrong keys, and each discarded a whole review.
- **File values.** Anywhere in a structured answer, an object that is exactly `{"$file": "<path>"}` is replaced by the runner with the UTF-8 text of that file before the result leaves the pod. The path is relative to `/workspace` or absolute inside it (links resolved); a file outside the workspace, one that does not exist, is not a regular file, is not UTF-8 or is over 512 KiB fails the task with an error that names it. The operation's output schema has to allow the object form where it allows the string, since the CLI's own check sees the answer before the files are read. A model writes a long value, such as a whole document, to a file as it works and names it, so the reply stays short: one model reply cannot always hold several documents, and a file survives the CLI summarizing its context. Added 2026-11-23: a dreamer whose rewrite came to ten documents could submit five in its one answer.
- **Orchestration tools.** Every Claude Code harness gets `Agent` and `TodoWrite`; `Skill` is available when skills are installed from the image or the bundle. Subagents inherit the parent's `--tools`, so a denied group's tools remain absent. Claude Code 2.1.123 lets user-defined agents set `permissionMode: bypassPermissions`, so the launch disables user, project and local settings (`--setting-sources` empty). Built-in delegation remains available. Skills load through a session plugin (`--plugin-dir`); the pinned CLI ignores `permissionMode`, hooks and MCP servers in plugin agent definitions. Old user-skill copies are removed at startup.
- **Pinned session protocols.** Claude 2.1.123 `--help` defines realtime stream-json input, partial output, and `--resume`; the matching [agent SDK 0.2.123](https://registry.npmjs.org/@anthropic-ai/claude-agent-sdk/-/claude-agent-sdk-0.2.123.tgz) defines newline-delimited user messages and `control_request` interrupt, with `jsonSchema` only at initialization. omp 18.14.1 [RPC mode source](https://unpkg.com/@oh-my-pi/pi-coding-agent@18.14.1/src/modes/rpc/rpc-mode.ts) defines `ready`, `get_state` (including `sessionFile`), `prompt`, and `abort`; [prompt-result handling](https://unpkg.com/@oh-my-pi/pi-coding-agent@18.14.1/src/modes/rpc/rpc-prompt-results.ts) distinguishes nonterminal retry/follow-up `agent_end`, which does not end a Daimyo turn. These protocols are covered by fake-CLI two-turn, interrupt, crash/resume, and delta tests; Claude additionally runs offline against the test Anthropic endpoint.
- **Native omp children.** The omp harness additionally enables built-in `task` and `wait`. Native children are parent-owned contexts, not A2A tasks or separate conversations. RPC subscribes to `progress` only after `get_state`, and requires a successful `set_subagent_subscription` acknowledgement before sending the first prompt. Child lifecycle/progress remains in the owning turn's tool stream. Terminal children fetch their actual final transcript through `get_subagent_messages` and project the result from the accepted `yield` tool-result details — success or abort, including last-turn reports and `type` sections — never a later assistant narration or rejected submission, preserving bounded full output for batched/async children without replaying child text as parent text. The transcript is schema-blind: a parent `task` call's `outputSchema` is not carried by child `yield` details, so transcript section merging cannot apply schema-declared array/scalar shapes; a finalized `details.results.output` (sync) remains authoritative over the transcript in either arrival order, and an async schema-bound child without that runtime result is limited to this schema-blind projection, which is not presented as schema-validated. With background jobs disabled, parent interruption explicitly sends `cancel_subagent` for active children, including detached jobs whose spawning tool already returned; terminal parent `agent_end` is held until cancellation and transcript acknowledgements settle. Nonterminal scheduling pauses do not close the turn. Closed child IDs are filtered from later human turns. Enabled sessions instead retain registered jobs across reply completion and foreground interruption, using the session-owned lifecycle and admitted delivery in section 11a.9.
- **Harness text and results.** All built-in harnesses retain every assistant text block as a durable final `text` event, preserving the `msg`/`block` of its live deltas. The transcript is the complete conversation output; the operation's `{text}` result is the last assistant answer, not concatenated progress narration (Claude Code's native result, omp's last assistant text).
- **Model slots.** Optional `harness.models: {small?, subagent?, compaction?}` pins secondary model aliases. Each alias must occur in a model grant (`HarnessModelSlotNotGranted` otherwise), and unsupported slots refuse compilation (`HarnessModelSlotUnsupported`). Unset slots fall back to `harness.model`. Claude Code 2.1.123 maps `small` to `ANTHROPIC_SMALL_FAST_MODEL` and `ANTHROPIC_DEFAULT_HAIKU_MODEL`, and `subagent` to `CLAUDE_CODE_SUBAGENT_MODEL`; it exposes no compaction model dial. omp 18.14.1 maps `small` and `subagent` to `modelRoles.smol` and `modelRoles.task` in `config.yml`, registers their aliases in `models.yml`, and sets the main entry's `compactionModel`. Every omp alias asks for 65,536 output tokens (`maxTokens`; omp's default is 16,384), or the alias's own output cap when the gateway reports a lower one; LiteLLM clamps the request to the chosen backend's cap. Before it builds the omp driver the runner reads `GET <model base>/models` through the sidecar (5 s timeout) and takes each alias's `max_input_tokens` and `max_output_tokens` when they are positive integers. For an alias with a known window the driver writes `contextWindow` in `models.yml` and a fixed compaction trigger `compaction.modelThresholds["daimyo/<alias>"] = "f<window − maxTokens − 24,576>"` in `config.yml` (never below half the window): omp's default reserve of 15% of the window would otherwise still admit input plus 65,536 output tokens beyond the window. The 24,576-token margin covers one tool result (omp truncates at 50 KiB, up to ~20,000 real tokens) landing between omp's context checks plus its characters/4 estimate drift. A failed, slow or incomplete answer logs a warning and leaves that alias's limits unknown (no `contextWindow`, no trigger, `maxTokens` 65,536); it never fails the task. For `moira/*` aliases the list reports the alias's static default deployment, not the model Moira routes a request to. Claude Code has no equivalent wiring: the runner does not read the list for it. The broker sends the complete grant models list to LiteLLM when minting the key; neither proxy narrows it to the main model.
- **Not a built-in harness.** Codex is not a built-in harness; an image agent or a `harness.image` may run it. The built-in CLI kinds are `claude-code` and `omp`; `molecule` runs as wasm instances in the molecule runner pool instead of a pod (`docs/specs/2026-10-25-molecule-runtime-design.md`). An Agent whose `harness.kind` is `codex` is refused at admission: the CRD enum rejects it, and a value that still reaches the compiler is not a known kind.
- **Image agents are unchanged**; `image` and `harness` are mutually exclusive (condition `HarnessAndImage`; neither is `ImageMissing`).

### 6.4 Outcomes (M7)

A task (or session turn) may carry an **outcome**: Daimyo grades the agent's result against a rubric and, while the grade fails and iterations remain, sends the feedback back so the agent tries again.

```json
"outcome": {
  "rubric": "# Must cite sources\n- every claim names its source",
  "grader": "qa/checker.grade",
  "maxIterations": 3
}
```

| Field | Rule |
|---|---|
| `rubric` | Markdown text, or `{configMap, key}` resolved from the org's config namespace at admission. Required, non-empty, at most 64 KiB. A missing ConfigMap key, an empty rubric or one over the cap is `invalid-input` (422). |
| `grader` | `<agent>.<operation>` in the same project, or `<project>/<agent>.<operation>` in the same org. Absent means the org's built-in grader (§6.4.1). The named operation must exist on a `Ready` revision of `stable`; otherwise `invalid-input`. |
| `maxIterations` | 1–10, default 3. One iteration is one agent attempt plus the grade of its result. |

**The loop.** The agent attempt runs exactly as a task without an outcome. When it ends with a schema-valid result, Daimyo starts the grader as its own task, fresh context, input `{rubric, result, artifacts}` where `artifacts` is `[{name}]` of the artifacts the attempt stored. The grader's output schema is `{passed: bool, criteria: [{name, passed, note?}]}`; output that does not match it fails the outcome with reason `outcome` and message `grader output did not match its schema`, without retrying.

- **Pass.** The attempt ends `succeeded`. The result stored is the agent's result; the grades are recorded beside it.
- **Fail, iterations left.** The feedback goes back to the agent. A session turn or a harness agent stays in its pod: the same task goes back to `running` and receives another `message/stream`, its input the previous input plus `feedback` (the grade, `{passed, criteria, iteration}`). An image agent gets a new task of the same operation and principal, its endpoint re-resolved from `stable` (a task row keeps no endpoint, so a caller admitted on another endpoint retries on `stable`) and its deadline the caller's remainder, with that `feedback` merged into `input`; the new task carries the outcome with one fewer iteration allowed and names the caller in `outcome.caller`, and the original task waits, non-terminal, until the follow-up ends. The caller's task (the one the API returned) is the one whose verdict is final: the follow-up's terminal state, result and failure reason fold onto it, and every grade is recorded against it whichever attempt produced it.
- **Fail, no iteration left.** The task ends `failed` with reason `outcome`.
- **The attempt itself fails** (agent error, schema, budget, deadline, cancel, lost, limits, start): the outcome loop stops and that failure stands. No grader runs. Cancelling the task cancels its in-flight grader and follow-up through the call cascade (§8.5).
- **The grader task fails** (any terminal state but `succeeded`): the outcome fails with reason `outcome` and a message naming the grader's state. It is not retried.

**Grades.** Every grade is a row of `task_grades` (org, task, iteration starting at 1, `passed`, `criteria`, the grader's task id, when) and a `daimyo.task.graded.v1` event on the task's event subject with that data. `GET /v1/tasks/{id}` includes `grades` (every attempt's grade, in order) once the task is terminal, and omits the field before that. The same list is in the archive record.

**Budget.** The grader task and every follow-up are calls of the caller's task (§7.3), so Cedar sees them as the caller's principal acting through the task. Their spend is ledgered on their own task rows; the caller's archive cost sums its calls' ledger rows in, and `daimyo_spend_usd_total` counts each task's own spend under its own org, project and agent — which is what "grader spend counts against the same budget" means. Each of them is still admitted against the org and project budget on its own projection, and each is bounded by rule 2 of §7.4: the graded agent's revision must list the grader's `<agent>.<operation>` in `calls` and — because an image agent's follow-up re-invokes its own operation as the caller's call — its own `<agent>.<operation>` too, or the follow-up is refused and the outcome fails with a message naming the refusal.

**Surfaces.** REST body field `outcome` on task create and on session create and send (a turn's outcome covers that turn only). MCP `task_create`, `session_create` and `session_send` take the same object. `daimyoctl run` takes `--rubric <file.md>` (with optional `--grader` and `--max-iterations`).

**Limits.** `maxIterations` above 10 or below 1 is `invalid-input`. A follow-up past the caller's deadline ends the outcome `timed_out`.

#### 6.4.1 Built-in grader

An org's built-in grader is the agent `grader` in project `grader`, operation `grade`: a declarative harness agent (§6.3) on `claude-code` with the `moira/flash` model alias, `maxTurns: 1`, and a fixed system prompt that grades `{rubric, result, artifacts}` and returns only the grade JSON. Its input schema requires `rubric` (string) and `result` (object) and allows `artifacts` (array of `{name}`); its output schema is the grade object above. Daimyo does not create it: an org that wants the default applies that `Agent` (the chart ships it as an example), and a task that names no grader while the org has none is `invalid-input`.
### 6.5 Runtime state: PostgreSQL

All tables carry `org_id`; row-level security restricts every query to the org of the authenticated principal (§7.5).

| Table | Purpose |
|---|---|
| `orgs`, `projects`, `agents`, `revisions`, `config_bundles` | Compiled configuration mirrored from CRDs |
| `tasks` | One row per task (§8) |
| `task_events` | Append-only events per task (sequence, CloudEvent JSON) |
| `grants_issued` | Every credential minted, with expiry and revocation time. `workload_id` is the task id or the session id and `workload_kind` (`task` or `session`) says which, so a session's grants are never stored as a task's |
| `deskplane_cleanup` | Deskplane release intents, keyed the same way: `workload_id` plus `workload_kind` |
| `sandboxes` | Sandbox rows (§10). `owner_kind` is `task`, `session` or `principal`: a session's sandboxes survive cooling, are deleted when the session closes, and their TTL is clamped to the session's `expires_at` plus the cancel grace (§8.5) |
| `workflow_runs`, `workflow_steps`, `approvals` | Workflow state (§11) |
| `timers` | Durable timers (`due_at`, `kind`, `target_id`) |
| `event_waits` | Workflow steps waiting on events (subject, CEL filter, deadline) |
| `idempotency_keys` | Request and message keys to created resource IDs |
| `ledger` | Spend per task, aggregated per agent, project, org, month |
| `outbox` | Committed events awaiting publication; a row is deleted once JetStream acknowledges it |
| `audit` | Append-only, hash-chained audit records (§15.2) |
| `sessions` | Session rows (§11a); each turn is a `tasks` row with `session_id` set |
| `schedules` | Cron schedules mirrored from Agent and Workflow CRs (§12.6) |

Mirrored rows (orgs, projects, agents and their endpoints, config bundles, sandbox classes, workflows, policies) follow their CRs: deleting a CR removes its rows, so authorization, routing and triggers stop using it. An agent's revisions stay for history but are retired (`revisions.retired_at`; `Ready=False`, reason `AgentDeleted`): a retired revision never resolves again, pinned or `latest`, and the agents routes list it with `ready: false` and `retiredAt`. A recreated agent numbers its revisions after them, compiles fresh revisions even for unchanged content, and an endpoint pinning a retired id is `revision-not-ready`. After every full list of a kind (at startup and on each relist) the controller also removes the rows of CRs that are gone, covering deletes made while no controller watched. New tasks for a deleted agent are refused `404`; runs of a deleted workflow fail with `workflow ... is gone`.

Migrations are forward-only (`sqlx migrate`). One that servers from before it can run beside, because it only adds tables or optional columns they never look at and nothing goes wrong when they write for a while without filling them, is named `NNNN_additive_<what>.sql`. An older image's migrate step accepts such migrations from a newer image, so going back is a normal deploy of the older image; it refuses any other migration it does not know. API request handlers run queries under a database role subject to RLS, with `app.org_id` set per transaction from the authenticated principal; engine loops that span orgs (timers, outbox, adoption, sweeps) use a separate role and always filter by `org_id` explicitly.

## 7. Identity and authorization

### 7.1 Inbound authentication

Every request carries a bearer JWT. The API accepts a token only if its `iss` is listed in the target org's `Org.spec.issuers`, its signature verifies against that issuer's JWKS (cached, refreshed on unknown `kid`), `aud` contains `daimyo`, and `exp`/`nbf` hold. When the matched issuer entry sets `requiredClaims`, every entry must match the token's claim value — an exact value, or a glob where `*` matches any task of characters and `?` any single character — so one shared issuer (e.g. GitLab) is scoped per org. When the claim is an array of strings (e.g. `groups`), the entry matches if any element matches; an array with a non-string element rejects the token. Principals:

| Principal type | Source | Example |
|---|---|---|
| `User` | Human OIDC login (Keycloak) | `user:shdrch` |
| `Service` | Service OIDC: GitLab CI ID token, Kubernetes projected service-account token, OAuth client credentials | `ci:seven30/marrow`, `svc:kestra` |
| `Task` | A task token issued by Daimyo (§7.2), presented through the sidecar | `task:seven30/marrow/marrow/01J…` |

There are no API keys.

JWKS refresh rules (decided where §7.1 was open): a token whose `kid` is absent refetches the issuer's keys; a token whose `kid` is present but whose signature fails refetches once, so an issuer that reuses a `kid` for a new key recovers without a restart; a key set older than 15 minutes is refetched on the next token, so a retired key stops validating. Once keys are held, an issuer is asked at most once per 30 seconds, successful or not, so forged tokens cannot hammer it; a failed refetch keeps the last keys. An issuer with no keys yet is asked on every token, so an org provisioned after boot verifies on its first token. Refreshes are driven by traffic; there is no background timer.

### 7.2 Task identity: Daimyo as an OIDC issuer

Each org has an issuer `https://daimyo.home.shdr.ch/orgs/<org>` with discovery at `/.well-known/openid-configuration`, keys at `/jwks.json` and a token endpoint at `/token` (§7.6). The discovery document carries `issuer`, `jwks_uri`, `token_endpoint` and `grant_types_supported` (the token-exchange grant alone). Signing keys live in OpenBao Transit (`transit/keys/daimyo-<org>`, ES256), rotate every 30 days, and old keys stay in JWKS for 7 days after rotation.

Task token claims:

| Claim | Value |
|---|---|
| `iss` | org issuer URL |
| `sub` | `task:<org>/<project>/<agent>/<task_id>` for a one-shot task; `session:<org>/<project>/<agent>/<session_id>` for a session pod (§11a) |
| `aud` | one destination per token (`daimyo` for Daimyo API calls) |
| `exp` | the workload's deadline + 5 minutes |
| `org`, `project`, `agent`, `revision`, `operation`, `trigger` | the workload's context |
| `act` | delegation chain (§7.3) |

v1 uses task tokens for Daimyo API calls made by agents (through the sidecar) and in audit records. A token minted for one release action carries a `purpose` claim (`deskplane-release`) and is no runtime identity: the token endpoint never exchanges it (§7.6). Federation of external systems on task tokens (OpenBao JWT auth, cloud providers) is enabled by the published discovery documents and is configured per destination in v1.1.

### 7.3 Delegation

When a task creates another task or a sandbox through the Daimyo API, the new resource records the calling principal, and the new task's token carries `act: {sub: <caller sub>, act: <caller's act>}` (RFC 8693 actor claim). Cedar policies can reason about the chain; audit records keep it.

A task's calls end with it: when a task is cancelled, times out, or is lost, every non-terminal task it started through a call (`principal` = `task:<org>/<project>/<agent>/<id>` of the caller, created by API, A2A, or MCP) is cancelled with reason `canceled` and message `parent task <id> ended <state>`, recursively down the call tree (§8.5). A caller that succeeds, fails, or needs review leaves its calls running. Tasks the caller's events triggered, its sessions' turns, and workflow runs it started are not calls and keep their own lifecycle.

### 7.4 Authorization: Cedar

Entities: `User`, `Service`, `Task`, `Group`, `Org`, `Project`, `Agent`, `Operation`, `Task` (as resource), `Workflow`, `WorkflowRun`, `Approval`, `Sandbox`, `SandboxClass`, `File`, `Schedule`.

A session pod's token is the same `Task` entity as a one-shot task's, so policies that name the entity keep their meaning for both; the entity carries one extra attribute, `workload_kind` (`"task"` or `"session"`), that a policy can match on. A `Task` resource names a task row and carries `workload_kind = "task"`.

Actions: `agent::invoke`, `agent::read`, `task::read`, `task::cancel`, `workflow::start`, `workflow::read`, `workflow::cancel`, `approval::read`, `approval::resolve`, `sandbox::create`, `sandbox::use`, `sandbox::delete`, `artifact::read`, `artifact::write`, `file::read`, `file::write`, `file::delete`, `audit::verify` (no baseline permit; org admins get it from an org `Policy`), `schedule::read`, `schedule::pause`, `schedule::resume`, `schedule::run`.

Configuration actions: `project::create`, `project::delete`, `agent::create`, `agent::update`, `agent::delete`.

All seven schedule actions (`schedule::create`, `schedule::update`, `schedule::delete`, `schedule::read`, `schedule::pause`, `schedule::resume`, `schedule::run`) authorize a named `Schedule`, for both nested and standalone definitions, never the owning Agent or Workflow. `Resource::Schedule {org, project, kind, owner, name}` has a Project parent and string attributes `org`, `project`, `kind`, `owner`, `name`; its entity ID encodes org/kind/owner/name unambiguously, while `name` is only the schedule name. Standalone schedules use `kind = agent`, `owner = target.agent`. A policy can restrict `resource.name like "orion-*"` without granting access to other names. Existing org policies that explicitly scope `schedule::*` to Agent/Workflow entity IDs must migrate to Schedule entities. Project-parent and org-based permissions retain their ancestry. Creating or retargeting through the API additionally authorizes `agent::invoke` on the target Operation with the same caller context as task admission; there is no `task::create` action to substitute. GitOps authors instead need Kubernetes RBAC to write the CR.

The baseline grants all seven schedule actions only to org admin users, not broadly to org users or services. Existing non-admin or service permissions naming Agent/Workflow parents must migrate to explicit Schedule policies, using Schedule attributes or Project ancestry as appropriate. This prevents a broad parent grant from defeating name-restricted service policies; it does not add global service privileges.

Built-in baseline policies (always on):

1. A principal may only act within the org whose issuer authenticated it.
2. A `Task` principal may invoke only operations listed in its revision's `calls`, may create only sandbox classes listed in its revision's `sandboxes`, may use and delete only sandboxes it owns, and may write artifacts only for itself.
3. `approval::resolve` requires the principal to match the task's assignees.
4. A workflow schedule's principal `schedule:<org>/workflow/<wf>/<name>` (§12.6) may `workflow::start` and `workflow::read` the workflow `<wf>` it names, and `workflow::read` the runs it owns (`WorkflowRun.owner == principal.sub`). It reaches no other workflow and no other schedule's runs.
5. A user may `approval::read` an approval it is an assignee of, directly or through one of its groups: the same test rule 3 applies to `approval::resolve`. An approval list shows the rows the principal may read, withholds the rest, and writes one audit row for the list (§15.2).
6. A user may `workflow::start` and `workflow::read` the workflows of its org, and `workflow::read` and `workflow::cancel` the runs it started (`WorkflowRun.owner == principal.sub`). Ad-hoc `workflow-scripts:run` and `:save` authorize `workflow::start`, so they follow the same rule. Rule 1 confines these to the org, and an org `Policy` `forbid` overrides them.
7. Configuration actions above are permitted by default only to a `User` whose authenticated org issuer's groups claim contains the literal `admin` (`Group::admin`). A group path such as `/admin` does not match. Rule 1 still forbids cross-org actions; org `Policy` permits may widen access and explicit forbids override permits. `Service` and `Task` principals have no default configuration-write grant.

Org and project `Policy` resources add permits and forbids on top. Each resource's `spec.text` is parsed as a Cedar policy set: it may hold several `permit` / `forbid` statements and may carry annotations. A statement annotated `@id("...")` keeps that id; any other statement is named `<name>#<n>` where `<name>` is the `Policy` resource's name and `<n>` is the statement's 0-based index in the text. Every admission decision is written to the audit log with the policy IDs that determined it.

Authorization is deny-by-default and fail-closed: an evaluation error in any permit or forbid denies the request, even if another permit applies. Every erroring policy ID is included in the denied decision's audit row and increments `daimyo_authz_policy_errors_total{policy}`. Evaluation grows its stack independently of the caller's available thread stack; stack exhaustion must never silently disable a policy. Attribute access that may be absent for a principal or resource kind is guarded with Cedar `has` checks.

The production `StoreAuthz` shares compiled authorizers across engine, API and workflow callers. Every lookup first reads all of the org's policy rows from PostgreSQL; only then may it reuse an `Arc<Authorizer>`. The cache key is the org plus SHA-256 of each policy's length-prefixed UTF-8 name and Cedar text, in the store's creation-time/name load order. Those are the effective inputs to `Authorizer::for_org`; project metadata, generation and update timestamps do not alter that input. Adding, deleting, renaming, reordering or changing effective policy text invalidates reuse immediately on the next lookup. There is no TTL or stale-on-error fallback: query and compilation errors fail closed even when an older authorizer is cached. Each source retains at most 64 orgs, evicting the oldest inserted org (FIFO); hits and policy updates do not refresh insertion order. Eviction changes compilation cost, not authorization. The global mutex covers only brief cache and gate-map operations, never compilation, database reads or awaits. A per-org async gate serializes misses, with a cache recheck after acquiring the gate; unrelated org hits do not wait for that compilation, and a compilation panic cannot poison the global mutex. The gate registry holds weak references only: expired gates are pruned on every miss, so live gate storage follows active org misses rather than org history; completed weak remnants cannot accumulate without being pruned by the next miss. Gates remain shared by in-flight misses even if the compiled entry is evicted. Overlapping requests use their own freshly read snapshots, and every later lookup compares its fresh fingerprint rather than trusting the last cache writer.

### 7.5 Org isolation layers

| Layer | Mechanism |
|---|---|
| Authentication | Issuers are per org |
| Authorization | Cedar baseline rule 1 |
| Data | PostgreSQL row-level security on `org_id` |
| Events | Separate NATS account per org |
| Execution | Separate task namespace per org |
| Signing | Separate task-token signing key per org |
| Storage | Separate S3 bucket per org |

### 7.6 Token exchange

A service that receives a workload token addressed to itself (an MCP gateway given a token whose `aud` is `meridian`) and must call another service as that same workload exchanges the token at the workload's own issuer. It does not sign an identity of its own. The endpoint is RFC 8693 token exchange and serves nothing else.

`POST /orgs/{org}/token`, `application/x-www-form-urlencoded`, no bearer token and no client authentication: the subject token is the credential.

| Parameter | Value |
|---|---|
| `grant_type` | `urn:ietf:params:oauth:grant-type:token-exchange` |
| `subject_token` | a task or session token this org issued |
| `subject_token_type` | `urn:ietf:params:oauth:token-type:access_token`, or `…:jwt` |
| `audience` | the one audience the new token is for |
| `requested_token_type` | optional; `urn:ietf:params:oauth:token-type:access_token` |

A parameter given twice, a second `audience`, `resource`, `actor_token` or `actor_token_type` is `invalid_request`. Other parameters are ignored.

**The subject token** is verified like a bearer task token (§7.1), against this org's keys only and with this org's issuer as `iss`, but whatever its `aud`: the caller holds it because the caller is that audience. It must have one string `aud`, a `sub` naming a task or a session of the org, an `exp` in the future (no clock-skew leeway, unlike §7.1), and no `purpose` claim. Then the workload must still be live: a task that is not terminal, or a session that is not `closed`.

**Policy** is `Org.spec.tokenExchange`, a list of `{from, to: [...]}`. The exchange is permitted when a rule's `from` equals the subject token's `aud` and its `to` contains the requested audience; rules with the same `from` add up. The default is deny: an org without the field exchanges nothing. `daimyo` is never a target, so no exchange yields Daimyo API authority. A rule with an empty `from`, an empty `to`, an empty audience in `to`, or `daimyo` in `to` makes the `Org` `Ready=False` with reason `TokenExchangeInvalid`; the token endpoint honours no part of such a rule, while the org's valid rules keep working.

**The issued token** is signed by the org's signer under its current `kid`, as every task token is. `sub`, `org`, `project`, `agent`, `revision`, `operation`, `trust`, `trigger` and `act` are copied from the subject token as they were signed, so the delegation chain (§7.3) arrives unchanged; no other claim of the subject token is copied, and the token carries no `purpose`. `iss` is the org issuer, `aud` the requested audience, `iat` the time of the exchange, and `exp` the earlier of the subject token's `exp` and `iat` + 5 minutes. An exchanged token can itself be exchanged only where a rule names its audience as a `from`.

Success is `200` with `Cache-Control: no-store`:

```json
{ "access_token": "<jwt>", "issued_token_type": "urn:ietf:params:oauth:token-type:access_token", "token_type": "Bearer", "expires_in": 300 }
```

A refusal is `400` with an RFC 6749 §5.2 body `{"error", "error_description"}`, also `no-store`; the description never contains the token.

| `error` | When |
|---|---|
| `invalid_request` | the body is not form-encoded; a required parameter is missing or repeated; `subject_token_type` or `requested_token_type` is another type; `resource` or `actor_token` is sent |
| `unsupported_grant_type` | `grant_type` is anything else |
| `invalid_grant` | the subject token is malformed, expired, signed by another key, issued by another org or issuer, carries `purpose`, names no workload, or names one that has ended |
| `invalid_target` | no rule permits the requested audience for the subject token's `aud`, or `audience` is longer than 255 bytes |

An unknown org is `404` and an unreachable store or signer `503`, both problem documents (§16), as on the org's discovery and JWKS routes.

Once the subject token has verified, the decision is an audit row (§15.2): action `token::exchange`, resource `orgs/<org>/token`, the workload's `sub` as principal with its `act` chain, decision `allow` or `deny`, and `detail` `{workload, from, audience}` plus `reason` on a denial (`audience-not-permitted`, `workload-ended`). A token is issued only after its `allow` row is written. A request whose subject token does not verify, or that is malformed, is refused without a row: nothing is known about its sender, and an anonymous caller cannot append to the org's chain. Every answered request counts in `token_exchanges_total{org,result}` (§15.4).

## 8. Task lifecycle

### 8.1 States

```mermaid
stateDiagram-v2
  [*] --> pending
  pending --> admitted: authz, quota, budget, schema ok
  pending --> rejected: denied
  pending --> canceled: cancel
  admitted --> canceled: cancel
  admitted --> timed_out: deadline
  admitted --> starting: grants minted
  starting --> running: agent ready, stream open
  starting --> failed: start error, agent refused the stream
  starting --> canceling: cancel
  starting --> timed_out: deadline
  running --> succeeded: result valid
  running --> needs_review: agent reports blocked
  running --> failed: agent error, schema invalid, budget
  running --> canceling: cancel or deadline
  running --> lost: pod gone, no result
  canceling --> canceled
  canceling --> timed_out
  rejected --> [*]
  succeeded --> [*]
  needs_review --> [*]
  failed --> [*]
  canceled --> [*]
  timed_out --> [*]
  lost --> [*]
```

Every transition is one PostgreSQL transaction that updates `tasks`, appends to `task_events`, and inserts into `outbox`. Every terminal transition schedules grant revocation and pod deletion in the same transaction.

### 8.2 Admission

A task is created by an API call, an A2A message, an MCP tool call, a trigger, or a workflow step. Admission, in order:

1. Resolve the agent endpoint to a `Ready` revision (canary weight applied). The agent must belong to the requested project; an agent outside it, an unknown agent, or an unknown endpoint is `not-found`, and an endpoint whose revision is not ready is `revision-not-ready`.
2. Cedar: `agent::invoke` on the operation.
3. Validate input against the operation's input schema.
4. Idempotency: API calls must send `Idempotency-Key`; trigger-created tasks use the JetStream message ID; workflow steps use `workflow_run_id/step_id/attempt`. A key is scoped to the org and the principal that sent it, and bound to a hash of the request (project, agent, operation, endpoint, deadline, input). The key is claimed before the task row is inserted, so concurrent repeats create one task and all return it. A repeated key with the same request returns the existing task; with a different request it is refused with `idempotency-key-reused`. A quota or budget rejection does not keep the key: retrying it with the same key is admitted once capacity frees.
5. Quotas: concurrent tasks per org, project, and agent. Admissions within an org are serialized for the count and insert, so concurrent requests never exceed a limit.
6. Budget: projected spend (operation `budgetUsd` grant) must fit the project and org monthly remainder in `ledger`.

Rejections return RFC 9457 problems (§16) and are audited; no task row is created for authorization failures, and a `rejected` task row is created for quota and budget failures so callers can observe them.

### 8.3 Launch (KataPodBackend)

1. Before a fresh launch without a recorded backend handle, remove any deterministic pod, grants Secret and config ConfigMap left by an interrupted start. Broker then mints grants (§9) and writes them to a per-task Kubernetes Secret `task-<id>-grants` in `<org>-tasks`.
2. Launcher creates the task pod:
   - `runtimeClassName: kata`, `restartPolicy: Never`, `automountServiceAccountToken: false`, `activeDeadlineSeconds` = deadline + 300. `priorityClassName` is `launcher.priorityClass` when that is set (Helm `config.launcher.priorityClass`); unset, the field is omitted and the pod takes the cluster default priority, which batch work can preempt.
   - Native sidecar `daimyo-sidecar` (init container with `restartPolicy: Always`) mounting the grants Secret; the agent container does not mount it. The sidecar and the sidecar-image init steps request 50m CPU and 64Mi but may burst to 500m CPU: under Kata the micro-VM boots within the pod's CPU quota, the sum of its containers' limits, so a tight limit stretches every start by seconds.
   - Agent container: revision image by digest, non-secret environment (§13.3), `/workspace` emptyDir sized by `resources.workspace`, `/run/config/bundle.json` from a per-revision ConfigMap, restricted security context, no privilege escalation. Each of the agent's `mounts` is a `persistentVolumeClaim` volume mounted at `/mnt/<name>` in the agent container and in the sidecar (§11c.4).
   - Labels `daimyo.shdr.ch/org`, `/project`, `/agent`, `/task`; no owner reference, so tasks survive Daimyo restarts.
   - A pod the cluster has no capacity for (a namespace `ResourceQuota` rejects it, "exceeded quota", or it remains unplaced and `Pending` at the end of the readiness wait) is transient: the task moves to `starting` with the capacity refusal on its state event (`message`), and the launch is retried with backoff (1 s doubling to 15 s) until the task's deadline, then fails `start` with the refusal as its message. Capacity retries reuse the grants minted for this launch.
   - A launch the Kubernetes API server's connection failed under (dropped, reset or never made, with the start's own cleanup done) says nothing about the task: it is retried with the same backoff, at most three times, with the failure on the `starting` state event, and then fails `start` with it. Added 2026-11-23: about one start in a hundred that day ended `failed` with `kubernetes api: ServiceError: error reading a body from connection`, among them a dream's checker after the dream it was to check had run for twenty minutes.
3. Wait for sidecar and agent readiness (`/readyz`, probed by the launcher every 250 ms) with a 300-second start timeout, bounded by the task deadline. An unplaced capacity-pending pod is retried as above; a scheduled pod, an image-pull error (including a sidecar image), or another non-capacity failure still fails readiness and ends `failed` with reason `start`.
   - Failed starts remove all three objects before returning. Pod deletion uses zero grace because scheduling can race a Pending-capacity timeout; the next attempt must not adopt a terminating pod or an old Secret. Cleanup failure is non-capacity and stops the launch instead of retrying over stale objects.
4. Open the A2A stream (`message/stream`) with the task input (§13.2); state → `running`.

### 8.4 Streaming and completion

The engine relays each A2A event into `task_events` and the outbox. On the terminal A2A event it validates the result against the output schema: valid → `succeeded`; `{blocked}` → `needs_review`; invalid → `failed` with reason `schema`; agent-reported failure (a `failed` terminal, or a JSON-RPC error answer to `message/stream`) → `failed` with reason `agent_error`, or `budget` when the failed terminal's data part says `"reason": "budget"`. A failure's message (the agent's own, or the launch error) is kept on the task as `failureMessage` (§14.1) and on its terminal `daimyo.task.state.v1` event as `message`. Then it reads final spend from LiteLLM for the task's model key into `ledger`, revokes grants, deletes the pod and the Secret, and writes the archive record (§15.1). The writer of the terminal transition settles the task exactly once (one ledger row, one archive record, one `daimyo_tasks_total` count).

**Session turns.** A session turn holds no model key of its own: the keys belong to the session (§11a.1), which spans many turns, so a turn's spend is the growth of the session's spend between readings. Each reading is the sum of the session's unrevoked model keys as LiteLLM reports them, and the session row keeps the last reading (`sessions.spend_read_usd`) and the turn that took it (`sessions.spend_read_turn`). When a turn ends, the engine reads the session and moves the growth since the previous reading onto the turn's `ledger` row; the previous reader's row is then final, since the growth after it is this turn's. A turn's row is final when its reading is final (every key reports a positive spend) and provisional otherwise; the sweeper corrects a provisional turn while it is the session's latest reader, by the growth since its reading, and settles it once final or after 30 minutes. Every revocation of the session's keys (close, going cold, renewal of the grants) reads them first, moves the growth since the last reading onto the latest turn, and rebases the reading onto the keys that remain. A close, or going cold, finalizes that turn: no later reading can move it. A reading that is not whole (a key with no figure yet, or a failed read) moves nothing, and the next whole reading takes the spend. Each reading claims the session's reading compare-and-set, so a spend is counted once even when two writers race.

### 8.5 Liveness, adoption, cancellation

- The engine replica that started a task holds a lease row (`tasks.lease_owner`, `lease_expires_at`, renewed every 10 s, TTL 30 s).
- Every claim of a task writes an owner name never used before, `<replica>#<ULID>`, so a replica that lost its lease cannot mistake its own later claim, or another replica's, for the one it held. The database compares the name in the transaction of every write a supervisor makes to its task, and in every renewal and release. Before a step outside the database (discarding or starting an instance, installing grants, sending the agent its message) the supervisor renews the lease; a refused renewal ends the supervision, which then touches neither the new claim's lease nor its instance. While the store has not answered for a whole lease, discarding and starting stand still. An engine never claims a task it still supervises. Each claim is logged with the previous and the new owner. Added 2026-12-24: an engine that stood still for longer than its lease while preparing a launch adopted its own task a second time, and the second launch deleted the first one's working pod.
- Before a launch discards what an unrecorded one left, it reads those objects' uids, then confirms its claim and re-reads the task: an instance recorded meanwhile is kept and reattached, else exactly those uids are deleted.
- If a lease expires, any replica adopts the task: if the pod still exists it reattaches with A2A `tasks/resubscribe`; if the pod is gone and no terminal event was recorded the task becomes `lost`. The resubscribe replays the A2A task's event history; the replayed events already stored in `task_events` are skipped, so each agent event is recorded (and counted against the caps) once.
- An expired lease is adoptable by any replica, including the one whose lease expired: adoption scans and claims match regardless of `tasks.lease_owner`. Any supervision failure that ends a supervisor without reaching a terminal state releases the task's lease so adoption takes it at once. When an unsupervised running task is adopted after its deadline has passed, or when its pod is gone and either a cancel was requested or its deadline passed, it is settled without starting another pod: `canceled` if a cancel was requested, else `timed_out`.
- Session turns use the session lease: a live pod's acknowledged in-flight turn is resubscribed before any queued turn starts. A turn with no stored acknowledgement is resent with the same `messageId` (the turn task id; outcome retries append `:<iteration>` so each attempt is distinct). Delivery before acknowledgement is ambiguous: agents must deduplicate that id to avoid duplicate execution or side effects. A transport/protocol failure or premature stream EOF is not proof of a gone pod and leaves the turn in flight for adoption to retry.
- Cancellation (API, deadline timer, or workflow): state `canceling`, send A2A `tasks/cancel`, wait 60 s, delete the pod. The supervising replica keeps renewing the lease through the wait. A replica that adopts a `canceling` task gives the agent only what is left of the 60 s, counted from the `canceling` transition, and ends it as that transition's reason says. Deadline-triggered cancellation ends in `timed_out`; others in `canceled`. A task that has not launched (`pending`, `admitted`) moves straight to `canceled`; cancelling a terminal task is `409 conflict`.
- Call cascade (§7.3): the transaction that moves a task to `canceling`, `canceled`, `timed_out`, or `lost` also sets `cancel_requested` on its direct non-terminal calls, with `cancel_message` = `parent task <id> ended <state>` (for `canceling`, the state the cancellation ends in: `timed_out` for the deadline, `canceled` otherwise). A crash cannot skip the cascade. Each call is then cancelled like any other cancel request, ends `canceled` with that message as its `failure_message`, and its own transition cascades to its calls in turn. A call already asked to cancel keeps its own message.
- The deadline is enforced from admission on: a task whose deadline passes before it is `running` (still `admitted`, or starting its pod; the readiness wait is bounded by the deadline) moves straight to `timed_out`. No agent acknowledged it, so there is no `tasks/cancel` and no grace; a task already past its deadline mints no grants and starts no pod. A launch the cluster still has no capacity for at the deadline fails `start` with the rejection instead (§8.3).
- Output caps: inline result ≤ 1 MiB, durable events ≤ 64 KiB each, ≤ 50,000 durable events per task; exceeding a cap fails the task with reason `limits`, and a result over the cap is not stored. Live `text_delta` hints (§13.4) are excluded from both event caps.
- **Agent stream failures (§8.5, §8.7).** A byte-stream error mid-transfer (e.g. `error decoding response body`) or EOF inside an SSE event is a transport failure, not skippable malformed content. A task supervisor locates the instance on every such failure. While the instance is alive it reopens the recorded A2A task's stream (never a fresh `message/stream`) after a backoff: 0.5 s, doubling per consecutive severing with no relayed progress, capped at 30 s. Any relayed event resets that streak. After 26 consecutive severings with no progress — the waits sum to about ten minutes — the agent is unresponsive and `durability.onLost` applies (resume with backoff, or end lost). Confirmed loss (`locate` answers none) applies `durability.onLost` at once. The task deadline bounds every wait. `Malformed` is reserved for content: bad UTF-8, missing `data`, invalid JSON, or invalid payloads. More than 3 consecutive malformed items sever the stream; any good item resets the count. For sessions, transport failure, premature EOF, or exceeding this bound ends supervision with an error, not an immediate terminal turn verdict. The session lease is deferred with existing failure backoff; adoption checks the pod, resubscribes the acknowledged in-flight turn if alive, or applies the existing durable-resume/lost-and-cold path when confirmed gone (§11a). Queued turns cannot overtake the in-flight turn.

### 8.6 Failure reasons

`start`, `crash`, `lost`, `timeout`, `budget`, `schema`, `agent_error`, `canceled`, `policy`, `limits`, `outcome` (§6.4: the grader rejected the result, or the grader task itself failed). The same enum appears in the API, events, metrics, and archive.

Every failure carries a message (`failureMessage`, and `message` on the terminal state event): the cause's own, else the reason's default. A timeout names its deadline (`the deadline of 20s passed`); a schema failure names the first rule the result breaks and where (`the result does not match the output schema: "verdict" is a required property`); a cancel names its caller (`canceled by <principal>`) or, for a call, the parent it ends with (`parent task <id> ended <state>`), or reads `canceled` with no principal; a lost task names its pod (`the task's pod disappeared`). A message is cut to 512 characters (`FAILURE_MESSAGE_MAX_CHARS`), ending in `…`.

### 8.7 Durable tasks (M7)

Adoption (§8.5) makes a task survive the loss of a server replica. Durability makes it survive the loss of its own VM: a task whose pod dies mid-turn resumes where it stopped instead of ending `lost`.

- **Journal.** While a task runs, the sidecar streams the task's progress to the org bucket under `tasks/<…>/<id>/journal/` as it happens, not at the end: every durable agent event (model output, tool call, tool result, checkpoint; never `text_delta`) with its sequence number, plus the files the agent declares as state (`/workspace` changes and the harness's own session files, e.g. Claude Code's session JSONL), synced incrementally at most every `journalInterval` (default 5 s) and at every tool result. The journal is the task's recovery point; the archive (§15.1) is still written at the end.
- **Resume.** `Agent.spec.durability: {onLost: resume | fail (default fail), maxResumes: 1–10 (default 3)}`. When a durable task's instance is gone (pod deleted, node lost, crash), the engine relaunches it on a new pod with the same task id, token lineage and grants, restores `/workspace` and the state files from the journal (same presigned-restore path as sessions, §11a), and sends the agent the contract's `resume` field: the last committed event sequence, the in-flight tool call if one was interrupted, and the journal location. Harness agents continue natively (Claude Code `--resume`, omp's session); SDK agents get `ctx.resumed` plus their last checkpoint. Event sequence numbers continue without gaps or repeats. Each resume emits `daimyo.task.resumed.v1`; after `maxResumes` the task ends `lost`.
- **Failed relaunch.** A relaunch of a `running` task that fails to start (its pod vanishes or is deleted before it is ready, or its stream cannot be opened) is the loss of its pod, not a failed first start. The failed attempt counts against `maxResumes`: the task resumes again while budget is left, else ends `lost` with a message naming the failed relaunch. A pod that disappears while the engine waits for its readiness is lost at once, not at the 300 s start timeout. Grants are revoked on the terminal transition as for any loss.
- **Resume backoff.** A lost durable task is not relaunched at once: resumes wait 1 s before the first attempt, doubling per attempt (2 s, 4 s, …) and capped at 60 s, bounded by `maxResumes` and the task's deadline. A cancel or deadline that lands during the wait settles the task (`canceled` / `timed_out`) instead of resuming it.
- **Replay safety.** A tool call interrupted by the crash is re-run only when it is known to be safe: MCP tools whose annotations say `idempotentHint: true` or `readOnlyHint: true`, Daimyo API reads, and SDK tools registered with `replaySafe: true`. Otherwise the agent receives a `tool_interrupted` result naming the call and any output already journaled, and decides itself. A call the sidecar carries out itself by moving a file (§9.6) is a tool call like any other here: the guard decides it by the tool's annotations before any byte moves, so an interrupted upload is answered `tool_interrupted`, never sent again on its own. Model calls are always safe to repeat; their spend counts once per attempt against the same budget.
- **Sessions.** Session-enabled agents journal continuously too; the journal's last committed event and state chain are the recovery point (§11a's idle snapshot remains the cold-storage path). For a running session turn, `durability.onLost: resume` takes precedence over the vanished-pod lost/cold behavior in §11a.2: restore the session journal chain on a new pod (falling back to the last saved workspace, or a fresh workspace before any chain or snapshot is committed), then redeliver the same turn with the same task id and `task.resume` before any queued turn starts. `task.resume.interrupted` and the sidecar's `resumeGuard` contain the list of still-open calls filtered to that turn, not calls from earlier turns. `maxResumes` is a per-turn budget (`tasks.resumes_used`); each confirmed pod loss spends one attempt and emits one `daimyo.task.resumed.v1` on that turn's task. Resume intent, its count and event are persisted atomically before preparation/relaunch, so a replica crash while preparing or starting the replacement recovers the intent without counting that loss again. Until the replacement acknowledges the turn, redelivery uses a stable message id per resume attempt; once acknowledged, adoption resubscribes its new A2A task id, never the lost pod's id. A broken or unterminated stream remains supervised and blocks queued turns. With `onLost: fail`, no durability, or an exhausted budget, §11a.2's lost/cold behavior applies instead. `POST /v1/sessions/{id}:fork {atTurn?}` copies the session's workspace and journal up to a turn into a new session that continues independently.
- **Workflows** are already durable at the orchestration level (§11.3, §11.5); a durable agent step is additionally durable inside the step.

Decisions recorded while building M7, where §8.7 left the mechanism open:

- **Journal layout.** A journal lives under its resource's prefix — a task: `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/journal/`, a session: `sessions/<project>/<agent>/<session_id>/journal/` — and holds `manifest.json`, event segments `events-<firstSequence>.jsonl` (one per flush; each line `{sequence, turn?, event}`), and state chains `state/base-<g>.tar.zst` plus `state/inc-<g>-<k>.tar.zst` (workspace-relative tars; the paths deleted since the previous archive ride on the manifest entry, not in the tar). The manifest — the recovery point — names the segments, the chains and the last committed sequence, and is rewritten after the objects it names are stored, so a crash between a data PUT and the manifest loses only the uncommitted flush. A fresh base starts a new generation after 32 increments; the manifest keeps the last 8 chains and 64 segments, and older objects are left to the prefix's retention. Object keys are absolute and never reused, so a fork's manifest names the parent's immutable objects without copying them.
- **The sink rides the grants file.** The engine writes a `journal` section into the per-task grants Secret (`{endpoint, region, bucket, prefix, accessKeyId, secretAccessKey, intervalSecs, startSequence, resumeGuard?}`) for every session pod and every pod of a durable task; the sidecar signs its own SigV4 requests with the server-held org credential — the same boundary as the `s3` grant (§9.1): the credential stays in the sidecar container and never reaches the agent. The agent posts each durable event it emits to `127.0.0.1:15000/journal/events` (`POST /journal/sync` asks for an immediate archive; `GET /journal/manifest` reports the recovery point), and `DAIMYO_JOURNAL=1` in its environment says the sink exists. The sidecar also archives on its own interval, so a quiet agent's file changes are still captured; the whole `/workspace` is walked incrementally (mtime and size), which covers the harness's own session files because its state dir lives under the workspace (§6.3).
- **Live hints bypass the sink.** `text_delta` events are not posted to `/journal/events`; only their final durable events reach the journal.
- **Sidecar journal startup fails closed.** Only an authoritative NotFound response for the manifest starts a fresh journal. An unreadable existing manifest, invalid JSON or unsupported manifest version returns an error rather than resetting the prior event sequence or state chain; a later successful read adopts that existing manifest unchanged. Startup remains not-ready and retries with the existing approval-poll backoff convention: an initial 200 ms delay doubles after each failure, capped at 2 seconds. Each failure is logged with the error and retry delay. Shutdown interrupts both an in-flight manifest read and the backoff wait, and the sidecar exits without starting listeners or writing journal state.
- **Restore.** A resumed or forked pod gets a `restore-journal` init container — `daimyo-sidecar restore-journal --manifest <presigned GET> --object <presigned GET>…` — that replays the chain the manifest names (base first, then each increment in order, removing the paths each records as deleted, every archive checked against its SHA-256) into `/workspace` before the agent starts: the same presigned-restore path as sessions (§11a.2), with the engine minting one GET per object from the manifest it read. A successful replay leaves a marker in the pod's spool naming the manifest it replayed, and the sidecar consumes it at startup: while it names the manifest the sidecar just read, the restored workspace is adopted as the journal's baseline — the restored state is already the committed chain, so the first sync archives only what the agent changes instead of re-packing and re-uploading the whole restore, which for a 200 MiB workspace held the journal's lock for minutes and failed the first turn of every resume. The marker is consumed either way: a sidecar restarted mid-pod, or a manifest that moved since the restore, re-bases the workspace rather than adopt changes the journal has not committed.
- **Journal waits are bounded by the deadline, not the clock.** The local journal calls — `/journal/turn`, `/journal/sync`, `/journal/events` — wait for the sidecar: `begin_turn` may hold the journal's lock for as long as a real archive takes, and that is correct waiting, not failure. The Python SDK sets no read timeout (httpx's 5 s default read a slow turn start as `ReadTimeout` and failed the turn), keeps a short connect timeout, and bounds the whole call by the task's deadline (§13.5) while one is still ahead; the TypeScript SDK's `fetch` carries no timeout, so it needed no change.
- **Concurrent archive writes.** Archives follow GNU tar-style live-backup semantics: every regular-file tar entry copies exactly the size declared by its header, limiting reads with `Take` so growth cannot spill into the next entry and zero-padding an early EOF after truncation. Descriptor/path identity, length, mtime and ctime checks report files changed during packing without rejecting the spool; the published archive stays structurally valid, but its contents are crash-consistent rather than an atomic point-in-time view. Changed journal entries remain dirty and are recaptured on the next sync even when their stat fingerprint is unchanged; deletions remain tracked in the manifest. Full workspace snapshots use the same policy, so going cold accepts a successfully uploaded crash-consistent snapshot instead of retrying merely because files changed. The sidecar result reports `changed_files`, and the engine adds that count to `daimyo_session_snapshot_changed_files_total{org}` only after successful snapshot-result parsing, never on upload failure; legacy results default to zero. Journal restore coverage and snapshot watermarks retain the proof requirements in §11a.2.
- **Replay guard.** The engine derives every interrupted call from the journal's kept segments: each `tool_call` with no matching `tool_result` in any of them, in call order. It hands the list to the relaunched pod's sidecar as the sink's `resumeGuard`; a single object from before the list reads as one call. The sidecar records each MCP server's tool annotations from the `tools/list` answers it forwards, JSON or SSE, before any allowlist or policy filters them. A retried `tools/call` that matches an armed call (same server, name and arguments) is forwarded only when the annotations say `readOnlyHint` or `idempotentHint`, and is otherwise answered with a JSON-RPC `tool_interrupted` result naming the call and any output already journaled. Each armed call is claimed once, after which the guard stands down for it and the agent's own calls pass. The `tool_interrupted` answer is journaled as the call's `tool_result`, so a later resume does not find the call open. `tool_call` events may carry an optional `server` (the MCP grant) so the guard matches exactly; where a harness omits it, the sidecar derives the server from the tool's name (see the next bullet). Daimyo API reads are safe by nature, and SDK-registered tools opt in with `replaySafe`. A tool whose annotations were never learned is not known safe, so its interrupted call is answered rather than repeated. A batch carrying armed calls takes its verdict as a whole (see the next bullet).
- **Replay guard, names and batches.** Claude Code journals an MCP call as `mcp__<server>__<tool>` and omp as `<server>/<tool>`, with no `server` field; the sidecar splits either form when it arms the guard and matches the tool its proxy sees. The harness adapters and the SDKs do not emit `server` yet, so this name split is what makes the guard match. A JSON-RPC batch carrying the armed call takes its verdict as a whole: when unsafe, nothing in the batch runs (the armed call is answered `tool_interrupted`, the other calls are refused with `-32600`, and the agent resends them one by one). The `tool_interrupted` answer is a valid MCP `CallToolResult`: `isError: true` with `structuredContent` `{status: "tool_interrupted", id, name, args, output}`.
- **Unreadable journal.** Before a resume the engine reads every segment the manifest names, retrying a read that fails or finds nothing up to three times, 250 ms apart. A segment still unreadable after the last try ends the task `lost` with the message `the journal could not be read to guard interrupted calls; not resumed`: the calls the segment held are unknown to the replay guard, so no pod is launched and none of them runs again. The resume attempt has already counted against `maxResumes`. A manifest that is missing or unreadable is different: the task relaunches with no restore and starts over from its input, as a non-durable task would.
- **Fork.** `POST /v1/sessions/{id}:fork {atTurn?}` (default: the parent's last queued turn; `atTurn` outside `1..turns` is `invalid-input`) requires `session::read` on the parent and `session::create` on its operation, and is idempotent under the caller's key. The fork is a new session owned by the caller: it starts `cold`, pins the parent's revision, and its journal manifest — written under its own prefix — names the parent's immutable objects filtered to `atTurn` (the newest chain whose base is at or before the fork point, its later increments dropped, `lastSequence` the parent's at that turn), so no bytes are copied; the parent's saved workspace snapshot is shared as the fallback restore. Its first launch restores that chain through the same `restore-journal` path, its turn numbers continue after `atTurn` (so the replayed transcript stays monotone), its event log starts empty with a `daimyo.session.v1` event naming `{forkedFrom, atTurn}`, and its resumed turns carry the parent's turns up to `atTurn` as `history` — the parent's context. The parent is untouched and both sessions journal independently afterwards. A fork point older than the chains the parent's manifest still keeps (§8.7 layout) restores from the oldest chain kept: the state is newer than asked for, which is the documented bound of `atTurn`.
- **Turn tags.** A state archive is tagged with the turn in progress when it was taken, so a fork at `atTurn` can restore only what the parent's turns up to `atTurn` wrote. The sidecar learns each turn's start from `POST /journal/turn` (the SDK posts it before the turn's CLI or handler runs): it archives what the previous turn left, then tags what follows. A turn's end is archived by `POST /journal/sync`. Session pods carry `DAIMYO_JOURNAL=1` like task pods, so their events reach the journal with their turn. A journal written before this rule has no tags and so no turn boundaries: a fork below its latest turn is refused with `409 conflict` (`the session's journal has no turn boundaries; this agent cannot be forked at a turn`), since restoring the parent's saved state would restore its later turns; a fork at its latest turn cuts nothing and goes ahead.

## 9. Broker and sidecar

### 9.1 Grant types

The grants file names the workload it serves: `workload: {kind: "task", id: "<task>"}` for a one-shot task, or `workload: {kind: "session", id: "<session>"}` for a session pod. A session's grants and token name the session, never a turn; its deadline is the session's `expires_at`. The broker records issued grants and Deskplane cleanup intents with `workload_id` and `workload_kind` (`task` or `session`, §6), rather than treating a session id as a task id.

| Kind | Minted as | Sidecar behavior |
|---|---|---|
| `model` | LiteLLM virtual key via the LiteLLM admin API with `max_budget` = grant `budgetUsd`, `duration` = task deadline + 5 min, `models` = grant model list, metadata `{org, project, agent, task}` | Reverse proxy `http://localhost:15001/` → LiteLLM, adding `Authorization: Bearer <key>` |
| `git` | The org's GitLab bot token from OpenBao `orgs/<org>/gitlab` (default `orgToken`), or a per-task PAT for the agent's GitLab user (`perAgent`) | Reverse proxy `http://localhost:15002/` to GitLab over HTTPS, adding the token; `repo` is an exact repository path or a namespace pattern (`so/*`, including subgroups), bounded by `Org.spec.git.allowedRepos` (empty permits any valid pattern). Only validated `/<repo>.git/` smart-HTTP paths (`info/refs`, `git-upload-pack`, `git-receive-pack`) are forwarded, case-sensitively; escaped or malformed repository paths are refused. `access: read` also rejects receive-pack discovery and requests. Invalid or out-of-allowlist patterns fail compile and API admission with `GitGrantInvalid`. |
| `http` | Per upstream: a secret from OpenBao (`auth: {secret: {secret: {path, key}, header, prefix?}}`), a task token with the upstream as `aud` (`auth: {taskToken: {audience}}`) for APIs that trust Daimyo's org issuer (§7.2), expiring at task deadline + 5 min, the agent's per-task GitLab PAT with `read_api` (`auth: {gitlab: {}}`, below) for the GitLab REST API, or nothing when `auth` is omitted, for upstreams without client auth that only network policy lets the task namespaces reach; the `grants_issued` row is recorded either way | Reverse proxy `http://localhost:15004/<grant-name>/…` → the grant's `baseUrl`, stripping the client's `Authorization`/`x-api-key`, adding the credential (if any); only the grant's `pathPrefixes` are forwarded. A grant with `internal: true` is not served there and has no environment variable: it exists only to carry the file rules of an `mcp` grant (§9.6) |
| `mcp` | Per server: a secret from OpenBao (`auth: {secret: {secret: {path, key}, header, prefix?}}`), a task token with the server as `aud` (`auth: {taskToken: {audience}}`) for MCP servers that trust Daimyo's org issuer (§7.2), the agent's per-task GitLab PAT (`auth: {gitlab: {}}`, below) for a GitLab-hosted server, or nothing when `auth` is omitted, for servers without client auth that only network policy lets the task namespaces reach; the `grants_issued` row is recorded either way | Reverse proxy `http://localhost:15006/<grant-name>/mcp` → the server's Streamable HTTP `url` exactly as given, stripping the client's `Authorization`/`x-api-key`, adding the credential (if any) and `Mcp-Session-Id` pass-through; optional `tools` allowlist enforced on `tools/list` (filtered) and `tools/call` (403 JSON-RPC error for others). Upstream redirects are never relayed: same-origin ones are followed by the sidecar (at most 5; 307/308 keep the method and body), anything else answers 502. The allowlist is enforced on the sidecar path only: for a server without client auth, an agent with shell or network tools can still reach the server directly if network policy allows it, so use `auth` (`secret` or `taskToken`) when the allowlist must be a hard boundary. Optional `files` rules let named tools take or give a workspace file by path, moved by the sidecar through an `http` grant (§9.6). The agent's env gets `DAIMYO_MCP_SERVERS` = JSON list `[{name, url}]` of its local endpoints |
| `s3` | The org bucket's server-held S3 credential (never in the VM) | S3-compatible endpoint `http://localhost:15007` (agent env `AWS_ENDPOINT_URL`, dummy keys, `AWS_REGION`); the sidecar validates each request's bucket/key against the grant's `prefixes` (`read` or `write` per prefix, placeholders `self` = this agent/session/task, `owner` = the caller), re-signs with SigV4, and streams bodies; anything outside → 403 S3 `AccessDenied`. `memory/` is never granted on this endpoint, read or write (§11c.3): only the sidecar's own memory sync opens it, with an internal credential the agent process cannot use |
| `kubernetes` | A Secret-bound TokenRequest for `serviceAccount` in `<org>-tasks`, expiring at the task deadline + 5 min (minimum 600 s); the pre-created grant Secret supplies the name and UID bound before pod creation, and deleting it at teardown invalidates the token. The operator provisions RBAC, and `Org.spec.kubernetes.serviceAccounts` explicitly allowlists names (absent or empty permits none). Invalid DNS subdomains or names outside that list fail compile/admission with `KubernetesGrantInvalid`. | Reverse proxy `http://127.0.0.1:15009/` to server config `kubernetes.apiServer` (default `https://kubernetes.default.svc`), verified using `kubernetes.caFile` (default `/var/run/secrets/kubernetes.io/serviceaccount/ca.crt`), stripping client credentials and injecting the token. RBAC controls paths; watches/logs stream; upgrades return 501. The agent receives only a credential-free kubeconfig, never the token. Pods carry `daimyo.shdr.ch/kubernetes: "true"` for the scoped network policy exception. |
| `tunnel` | A task token with `aud: <audience>` (`auth: {taskToken: {audience}}`), expiring at task deadline + 5 min | Outbound WebSocket client dialing the tunnel server; no agent-facing endpoint or env var. Reserved loopback ports (15000–15009, 8080) are always refused; optional `ports` allowlist enforced. On stream open, connects `127.0.0.1:<port>` over TCP and pumps data |
| Daimyo API (implicit) | The task token with `aud: daimyo` | Reverse proxy `http://localhost:15003/` → Daimyo API, adding `Authorization: Bearer <task token>` |
| `agents` (implicit) | Resolved `calls` from the caller's pinned revision, with the target endpoint's current operation schema and deadline | Built-in MCP server `http://localhost:15006/agents/mcp`, exposed only when at least one call resolves; creates child tasks through the loopback Daimyo API and returns their answers (§11a.8) |

When the org sets `Org.spec.litellm.team`, every `model` key minted for its workloads, tasks and sessions alike, is created with `team_id` set to that team, so LiteLLM enforces the team's model list and the quota router behind it routes only to models the team allows; an org without the field sends no `team_id`. Only the key joins the team: a session's shared budget user (§11a.9) is created without one, and its keys still attach to it. The org row is read from the mirrored `orgs` table at mint time, so a change reaches keys minted after the mirror updates, not keys already issued.

An `mcp` grant may not be named `daimyo` or `agents` (`GrantNameReserved`):
the sidecar serves its built-in memory MCP server (`memory_search`, §11c.3)
at `POST /daimyo/mcp` and its child-task tools at `POST /agents/mcp` before
every grant route. A grant of either name would never reach its upstream.
Compile and API admission both refuse it. The same name on another grant
kind is fine: only `mcp` grants take a `/<grant-name>/mcp` path.

`Org.spec.git.identity` defaults to `orgToken`; `perAgent` uses the GitLab user `daimyo_<org>_<agent>` and reconciles only Daimyo-managed group/project memberships from the revision's git grants (read = Reporter, write = Developer). Its per-task PAT is named `daimyo:<task>`, expires at 00:00 UTC on the UTC date after the grant expiry (deadline + 5 min, never earlier than tomorrow), and is revoked at task end. Configure the server's `git.adminTokenSecret = { path, key }` with a server-scoped OpenBao admin credential; it never enters the task. The existing required `git.defaultBaseUrl` remains the default host, with an optional org `git.baseUrl` override.

`auth: {gitlab: {}}` on an `http` or `mcp` grant sends that same per-task PAT as `Authorization: Bearer <token>`, with `read_api` added to its scopes (`write_repository` or `read_repository` when the set has git grants, `read_api` alone otherwise); a task still gets one PAT, and every git, `http` and `mcp` row that uses it records its `gitlab-pat:<id>` reference, so revocation, rollback and the orphan sweep delete it once. GitLab enforces `read_api`, so the grant reads but never writes, whatever its `pathPrefixes`. What the token sees is what the agent's user sees: the memberships its git grants reconcile, plus anything public or internal. The mint refuses the grant, before any GitLab call, in an `orgToken` org (there is no agent user to mint for) and when the grant's upstream origin is not the server's `git.defaultBaseUrl`, so the token only ever reaches the configured GitLab host.

Task and session launch environments set `GIT_AUTHOR_NAME` and `GIT_COMMITTER_NAME`, and `GIT_AUTHOR_EMAIL` and `GIT_COMMITTER_EMAIL`, from the first of these that exists: the agent's `spec.git.author` (`{name, email}`), the org's `Org.spec.git.author` (`{name, email}`, in either identity mode), and, in a `perAgent` org, the agent's GitLab user `daimyo_<org>_<agent>` with the email `<agent>.<org>@daimyo.invalid`. Server `git.identityEmailDomain` optionally replaces that email domain for both provisioning and commit attribution. So one author can be set for every commit of an org or of one agent whatever git config an agent writes, and only the attribution changes: a `perAgent` org still authenticates every push as the agent's user. With none of the three, the launch adds no Git attribution variables.

Example `http` grant (Siege filing issues):

```yaml
- name: gitlab-issues
  http:
    baseUrl: https://gitlab.home.shdr.ch/api/v4
    pathPrefixes: ["/projects/seven30%2Fbrink/issues"]
    auth:
      secret: { secret: { path: orgs/seven30/gitlab, key: token }, header: { name: PRIVATE-TOKEN } }
```

An upstream that trusts Daimyo's org issuer takes a task token instead:

```yaml
- name: deskplane
  http:
    baseUrl: https://deskplane.home.shdr.ch
    pathPrefixes: ["/api/sessions"]
    auth: { taskToken: { audience: deskplane } }
```

Every OpenBao secret a grant reads (`http.auth.secret.secret`, `mcp.auth.secret.secret`) must be a normalized path (relative, no empty, `.` or `..` segment, no `%`, `\`, `?`, `#` or whitespace) under the org's `Org.spec.secrets.openbaoPath` (`orgs/<org>` when unset). The config controller keeps a revision that breaks this out of `Ready` with reason `SecretOutsideOrg`, and the broker refuses to mint it, so one org's agents never read another org's secrets (§7.5).

Minting checks every grant before it mints anything, then records each credential in `grants_issued` the moment it exists, outside any caller transaction, under ids unique to that mint. A mint that fails part-way deletes the keys it minted (whatever it cannot delete stays recorded for the sweep), and the task ends `failed` with reason `start` instead of being retried.

### 9.2 Sidecar

`daimyo-sidecar` is a small Rust binary (hyper) that reads `/grants/grants.json` from its Secret mount, binds only to `127.0.0.1`, rejects requests outside each grant's allowed paths with `403`, never logs header values, and emits one OTel span per proxied request with status, bytes, and latency. It exits when the agent container exits. A request the sidecar makes itself to move a tool's file (§9.6) is recorded the same way, with its own method, upstream path and status.

The agent container never has the grants Secret mounted, never receives credentials in its environment, and reaches upstreams only through these localhost URLs. A compromise of the guest kernel or a container escape inside the Kata VM could read the sidecar's mount; that threat is accepted in v1 (§22).

### 9.3 Revocation

On every terminal state: delete the LiteLLM key, delete the grants Secret, delete the pod, and record `revoked_at` in `grants_issued`. A periodic sweep (every 5 minutes) revokes any grant whose task is terminal or whose expiry has passed. The sweep holds its own advisory lock (D17), shared with no other loop; a replica that finds it held retries every interval, and the holder sweeps as soon as it takes the lock, so grants a crashed replica left behind are revoked within one interval.

For HTTP/MCP grants with `taskToken.audience: deskplane`, the broker requires `deskplaneReleaseUrl`, the canonical API's HTTPS `/api/sessions/release` URL (not the MCP origin; HTTP is allowed only for loopback tests). At mint it upserts scoped identity claims and target per task/endpoint in the engine-only, org-isolated `deskplane_cleanup` table; no bearer is persisted or archived. Terminal completion never claims cleanup or calls the release endpoint: after backend deletion and committing the cleared backend handle it only makes the identity eligible. The dedicated singleton cleanup worker POSTs with a fresh two-minute token preserving the original identity and delegation, marked `purpose: deskplane-release`. Deskplane accepts this purpose only for the release endpoint, never as a renewed runtime capability. The request carries no owner selector; Deskplane releases only the authenticated actor's transient sessions, skipping persistent and pool sessions. Cleanup never runs inside grant-revocation transactions, and its failure cannot prevent model-key revocation or pod teardown. A dedicated small lazy `BYPASSRLS` cleanup pool isolates its due scan, claim, completion and defer statements from the engine/lease pool, and opens no connection while cleanup is disabled. The worker sleeps 30 seconds between passes independently of the general five-minute sweep and provisional model spend. It requires terminal tasks with no backend handle, or closed sessions with neither active nor retiring pod handles; orphan identity rows are also eligible. A durable next-attempt claim prevents overlapping workers from duplicating attempts. Renewals replace identity rows; live grant supersession never releases sessions. Batches process oldest-due work with 16 workers, a 12-second per-task limit and 20-second total tick budget; HTTP calls have a 10-second timeout and refuse redirects. Failures retain rows for retry without logging tokens or upstream bodies. With healthy bounded database latency, one healthy worker and a backlog served in the next eligible pass, the first success completes within 62 seconds after backend handles clear (one in-progress tick budget, one interval and one attempt), and one recoverable failure plus its retry within 114 seconds. The guarantee is at most 120 seconds after backend handles clear (teardown is done), not an unconditional terminal-to-release bound. Hung teardown falls back to Deskplane idle leases, bounded at 15 minutes. Outages and oversized backlogs also fall back to idle leases.

Closed-session release retains the pod in `retiring_pod_handle` throughout workspace save and backend finish; a failure or crash leaves an existing durable retiring-pod intent for recovery. Only successful backend finish clears that matching handle. Cleanup claims carry a generation incremented by every mint; success deletes only the claimed generation, never a concurrent newer identity. Failed calls back off from 30 seconds to five minutes, parking after three non-retryable 4xx responses (excluding 408/429), or 24 transient failures. Parked identities are retained for operator recovery rather than losing cleanup state; correcting endpoint/auth configuration and re-arming their due time resumes them. Attempts use the current validated canonical endpoint rather than a stale saved URL.

Retiring-pod adoption also protects closed sessions updated within `snapshot_timeout + SESSION_REAP_MARGIN` (60 seconds), matching orphan-reaper protection. API close runs without a session lease, so ordinary lease expiry must not interrupt its final workspace save. This grace delays only crash recovery, not the normal successful close or its cleanup eligibility.

The task supervisor renews its lease while `backend.start` is in flight as well as during capacity-retry backoff, so a slow launch cannot cause another replica to adopt it and mint duplicate grants. If a replica adopts an unlaunched task, its previous grants file is unreachable: first remove any unrecorded pod and Secret, then mint the replacement set and immediately revoke every superseded set before starting the backend. Cleanup or revocation failure stops the launch rather than letting a replacement pod reuse stale or revoked credentials.

Workload tunnel grants (`tunnel`) end when the sidecar exits with the pod (which terminates the outbound control WebSocket connection); task token `exp` bounds any credential leak.

### 9.4 Tool permission policies (M7)

Every tool an agent can call through Daimyo has a policy: `allow` (tasks), `deny` (refused, and hidden from tool lists), `ask` (paused for a person), or `auto` (rules decide allow/deny/ask per call). Policies are set per tool name or glob on `mcp` grants (`tools: [{name, policy, when?}]`) and on harness built-ins (`harness.tools: {bash: {policy, when?}, …}`). Defaults: MCP tools `ask`, harness built-ins `allow`, unlisted tools on an allowlisted grant `deny`. `when` is CEL over `{tool, args, agent, task, session, principal}` and makes `auto` rules, e.g. `args.command.matches("rm -rf|curl .*\\| *sh") ? "deny" : "allow"`.

- **Enforcement.** MCP calls are enforced by the sidecar before forwarding (the agent cannot bypass it: the credential lives there). A call the sidecar answers by moving a file (§9.6) is decided, parked and audited in the same place under the same tool name, before any byte moves; its approval shows the arguments as sent, the workspace path included. Harness built-ins are enforced by the harness's native permission hook (Claude Code `--permission-prompt-tool`, omp permissions) pointed at the sidecar's decision endpoint, which applies the same policy engine.
- **Approvals.** An `ask` decision creates an **approval** (the same resource as workflow approvals, §11.4) with the tool, arguments (secrets redacted), task/session, and requesting agent; emits `daimyo.approval.v1`; and holds the call. Resolution: `allow once`, `allow for this session`, or `deny` with an optional note returned to the agent, via REST, `daimyoctl approvals`, or MCP (`approvals_list`, `approval_resolve`, so from a phone). Unresolved approvals deny after `approvalTimeout` (default 10 min; the task keeps running and the agent sees the denial).
- **Audit.** Every decision (rule or person) is an audit record with the policy or approver.

Decisions recorded while building M7, where §9.4 left the mechanism open:

- **Two levels, one lattice.** Org-wide entries live on `Org.spec.toolPolicies: [{name, policy, when?}]` beside the agent-level ones (`mcp` grant entries and `harness.tools`). Each level yields a decision for the call — an `auto` entry resolves its `when` rule first — and the effective decision is the more restrictive of the two, `deny` > `ask` > `allow`, with the agent's own entry winning a tie: an org policy is a floor an agent cannot widen, and an agent may always tighten. When neither level has an entry, the kind's default applies (MCP `ask`, built-in `allow`). A grant's `tools` allowlist stays a hard boundary underneath all of this: an unlisted tool is refused and hidden before any policy is consulted, so an org `allow` cannot widen a grant.
- **Identity and order.** A built-in is named by its group (`bash`, `files`, `web`); an MCP tool by its name within its grant, and at org level by `<tool>` (any server) or `<grant>/<tool>`. Names are globs (`*`, `?`, as §7.1). Within one list the first matching entry in declaration order wins, so a specific name must precede a glob that would also match it.
- **Shorthands.** In an `mcp` grant's `tools`, a plain string is that tool allowed (the §9.1 allowlist spelling); in `harness.tools`, `false` or absent is off, `true` is on and allowed, and `deny` is off — a denied group's tools are never given to the CLI, so the model cannot see them.
- **The decision endpoint.** The sidecar binds `127.0.0.1:15008` before it reports ready, and only when the grants file carries a policy block, and serves `POST /permission` (`{tool, args}` → `{decision, reason?}`) plus `POST /mcp`, a minimal Streamable-HTTP server exposing one `permission_prompt` tool in the shape Claude Code's `--permission-prompt-tool` speaks. The harness runner probes it on every turn, not once at startup (which raced the sidecar's bind): when it answers, every enabled group goes through the hook (so an org policy binds a group the agent allows) and Claude Code's `MCP_TOOL_TIMEOUT` is raised above the approval timeout. A bundle that declares a built-in group with a policy other than `allow` waits up to 60 s for the endpoint and fails the turn with `the permission endpoint is unavailable` (`agent_error`) if it never answers; it never falls back to pre-approved. A bundle whose groups are all `allow` runs pre-approved when the endpoint does not answer.
- **Untrusted CLI configuration.** The Claude Code harness disables workspace hooks through inline `--settings`, never a writable settings file, and empty setting sources. Enabled background sessions install only trusted SDK control-wire hooks for durable launch registration and origin-aware permission checks; no workspace hook can approve calls first. Skills still resolve through the session plugin (§6.3).
- **`eval` (omp 18.22).** The omp `--tools` list is `task,wait` plus the enabled groups' tools; the `bash` group contributes `bash` and `eval` (persistent JavaScript cells that can call any enabled tool, MCP tools included, as `tool.<name>(args)`), because a cell is arbitrary code in the same sandbox as `bash`. The permission extension maps an `eval` call to the `bash` group, so it is denied, asked or auto-decided like a `bash` call (an `auto` rule reading `args.command` fails to evaluate on `eval`'s `{language, code}` input and denies). Calls a cell makes through omp's tool bridge raise their own `tool_call` and are checked again on their own group; MCP calls stay under the sidecar proxy's policy however they are made. `config.yml` sets `eval.py: false` (the image has no Python), `eval.tools.enabled: false` and turns the browser, archive, commit and disassembler preludes off. A cell's own file, network and child-process use (`sh()`, `fetch`, Bun APIs) is not a tool call and is bounded only by the sandbox, as for `bash`.
- **Native child tool policy.** omp children select tools from their agent definitions, not the parent's `--tools`. The explicitly loaded permission extension is inherited through native effective extension roots/preloaded factories (there is no `task.extensionInheritance` setting). The harness supplies resolved parent group policy in `DAIMYO_TOOL_POLICY`, sets `task.structured: true` (a child given an output schema returns through `yield`, validated against it; since omp 18.22 a child without a schema has no `yield` tool and its final message is its result), disables `task.speculativeLaunch` and sets `task.workerThreads: 0` (omp 18.17 can host children on worker threads; the job origin and this hook are bound to the main thread). The inherited hook rejects disabled groups and undeclared builtins locally even without `DAIMYO_PERMISSION_URL`; native `task`/`wait`/`yield` remain available and MCP tools retain sidecar grant enforcement. Enabled groups still consult the existing sidecar endpoint when present, including its blocking human-approval path. Children reuse the parent's model registry, sidecar credential and model-role routing, so model requests share the same grant and budget.
- **MCP discovery before the first prompt.** omp's `mcp.startupTimeoutMs` defaults to 250 ms: the first model prompt then carries only the MCP servers that answered inside that window, and the rest mount under `xd://` seconds later (a mount notice reaches the model only on a later turn). With the gateway's full roster (24+ servers, 600+ tools, about 20 s) agents saw a partial `xd://` listing and wrote to device names that did not exist yet (`No such tool: xd://mcp__…`). The omp driver writes `mcp.startupTimeoutMs: 30000` in `config.yml`, so omp waits for every granted server to settle (or 30 s) before the first prompt.
- **Tool approvals.** They are rows of the same `approvals` table with `kind = 'tool'`, carrying the task, session, mcp server, tool and redacted arguments; their decisions are `allow_once`, `allow_session` and `deny`, and a `deny`'s note is returned to the agent as the refusal's message. `allow_session` records a scope later calls of the same tool match — the same session, or the same task for a one-shot task — so a person is asked once. For a one-shot task, assignees are the task's creating principal when it is a user; a task started by a service, trigger or another task has none, and an org `Policy` permitting `approval::resolve` is how its approvals are decided. The expiry is `approvalTimeout` clamped to the task's deadline, a poll past it expires the row, and a sweep under its own advisory lock (D17) expires the rest and cancels the approvals of tasks that ended.
- **Workload routes.** A one-shot task's sidecar parks through `POST /v1/tasks/{id}/tool-approvals`, polls `GET /v1/tasks/{id}/tool-approvals/{approval}` and audits through `POST /v1/tasks/{id}/tool-calls`. A session's sidecar uses `POST /v1/sessions/{id}/tool-approvals`, `GET /v1/sessions/{id}/tool-approvals/{approval}` and `POST /v1/sessions/{id}/tool-calls`. Each route accepts only that workload's own token, using the grants file's `workload` (§9.1), not the pod name or `DAIMYO_TASK_ID`, to select the route. Parking and audit of a session resolve it to its running turn's task, and a session with no running turn answers `409 conflict`. Tool approvals are assigned to the session's creating user (when its owner is a user), even when another principal submitted the turn. Assignment does not itself grant `approval::resolve`: the usual org `Policy` permit is still required, and the baseline assignee restriction still applies. Polling checks that the approval belongs to that session and stays bound to the original parked task: after that turn stops running it answers `409 conflict`, even if a later turn is running, so a late human resolution cannot release a call from an ended turn.
- **Audit.** A rule decision is an audit row with action `tool::call`, the deciding entry as its policy id (`agent:desktop_*=ask`, `org:*delete*=deny`, `default:mcp-ask`, `allowlist`), and the redacted arguments in its detail; a person's decision is the `approval::resolve` record §11.4 already writes, and the sidecar also writes the outcome as a `tool::call` row whose policy id names its source: `approval:<id>=allow_once`, `approval:<id>=allow_session`, `approval:<id>=deny`, `session-allow` for a call a session scope allowed without a new approval, or `approval:<id>=expired` for an expiry denial. An `allow` whose audit row could not be written is refused, so no decision escapes the chain. The timeout comes from `[toolPolicies] approvalTimeoutSecs`.
- **Expiry.** An approval that expires denies its call with a well-formed tool result: an MCP `CallToolResult` with `isError: true` and the denial as its text, inside the JSON-RPC result of the request. The task keeps running and the agent sees the refusal. The engine does not treat one malformed event in an agent's stream as the instance being lost.
- **Org changes reach running tasks.** When an Org's `toolPolicies` change, the engine rewrites the grants file of every running task and session of that Org with the new policy block on its next lease heartbeat, including during an active session turn, through `Backend::replace_grants` without reminting credentials; the sidecar's policy watch rebuilds its policy state when the grants content changes, so an emergency deny stops in-flight calls. On Kubernetes the rewrite is a patch of the task's grants Secret, which the kubelet delivers into the pod on its own sync cycle, so a running task sees the change within about two minutes (observed 56–92 s); a task started after the change sees it at once.
- **Policy block.** The grants file carries a policy block whenever it holds any `mcp` grant, so a grant with no `tools` list gets the default MCP `ask` and every decision on it is audited.
- **Approval authority.** The baseline rule that refuses `approval::resolve` to non-assignees applies only to approvals that have assignees. An approval with no assignees is decided by org `Policy` permits alone, and is denied when none permits it.
- **Org admission.** An Org's `toolPolicies` `when` expressions, and an `auto` entry without `when`, are checked at reconcile; an invalid entry makes the Org `Ready=False` with reason `ToolPolicyInvalid`.
- **Resolution audit.** An `approval::resolve` audit row records the decision, the resolver's principal, and the deny note truncated to 256 Unicode characters.
- **daimyoctl.** `daimyoctl approvals resolve` takes `--note`, and `--values` is optional.

### 9.5 Workload tunnel client

A `tunnel` grant lets a browser session the task owns in an upstream service (Deskplane) load the task's own `localhost:<port>`, so an agent building a web app can open and screenshot what it serves. Nothing connects into the pod: the per-task `daimyo-sidecar` dials out to the grant's `url` and relays connections back to loopback. The agent sees no endpoint or env var; it just serves on `localhost`. The wire protocol is shared with the server, whose side is specified in Deskplane's SPEC.md ("Workload Tokens and Tunnels").

- **Control channel.** The sidecar opens a WebSocket to `url` with `Authorization: Bearer <task token>` and subprotocol `deskplane-tunnel.v1`, and reconnects with exponential backoff (0.5 s to 15 s plus jitter) until the sidecar stops or the token's `exp` passes.
- **Opening a stream.** For each server frame `{"type":"open","id":"<id>","port":<port>}` the sidecar answers `{"type":"refused","id":"<id>","reason":…}` with:
  - `denied` for a platform port (`contract::ports::RESERVED`: the sidecar's 15000–15009 and the agent's 8080), and for a port outside the grant's `ports` allowlist when one is set;
  - `unreachable` when 64 streams are already open, or when a TCP connect to the loopback at `<port>` fails or exceeds 2 s. The sidecar tries `127.0.0.1`, then `[::1]`: a dev server bound to `localhost` often listens on the IPv6 loopback only (Node resolves `localhost` to `::1` first).

  An `id` that is not 32 hex characters is ignored, so a server can never steer the data URL.
- **Data channel.** Otherwise the sidecar dials `<url>/streams/<id>` (same bearer and subprotocol) and relays bytes between the TCP connection and binary WebSocket frames until either side closes, which closes the other.

### 9.6 Tool files

An agent's tools are remote MCP servers, and MCP carries a file only as base64 inside a JSON-RPC message. The sidecar reads a request whole up to 4 MiB, gateways cap a result near 1 MiB, and every byte passes through the model's context: an assistant could not bring a 740 KB PDF from Nextcloud into its workspace. Tool files let a tool call name a file by path instead, and the sidecar — which already holds the credentials, enforces the policies, streams bodies for `http` and `s3` grants and has a writable view of the workspace (§11c.2) — moves the bytes.

**This is a Daimyo convention, not MCP.** The MCP specification has no way for a client to hand a server a file by reference; an experimental `io.modelcontextprotocol/files` extension was still changing when this was written, and nothing here implements or anticipates it. The MCP server never sees the convention: a call that uses it is not forwarded to it at all. What the server must offer is a plain HTTP way to the same file (WebDAV for Nextcloud), which is what the rule names.

**Rules.** An `mcp` grant's `files` is a list of rules, one tool each:

```yaml
- name: nextcloud
  mcp:
    url: http://litellm.litellm.svc.cluster.local:4000/mcp/nextcloud
    tools: [nextcloud-nc_webdav_read_file, {name: nextcloud-nc_webdav_write_file, policy: ask}]
    files:
      - tool: nextcloud-nc_webdav_write_file
        upload:
          argument: content            # the argument that may carry a file
          via: nextcloud_files         # an http grant of this agent
          method: PUT                  # PUT (default) or POST
          path: /remote.php/dav/files/abc/{path}
          headers:
            - {name: If-Match, argument: if_match}
            - {name: If-None-Match, value: "*", unlessArgument: if_match}
      - tool: nextcloud-nc_webdav_read_file
        download:
          via: nextcloud_files
          path: /remote.php/dav/files/abc/{path}
- name: nextcloud_files
  http:
    baseUrl: http://nextcloud-server.nextcloud.svc.cluster.local
    pathPrefixes: [/remote.php/dav/files/abc/]
    auth: {secret: {secret: {path: orgs/personal/nextcloud, key: basic}, header: {name: Authorization}, prefix: Basic}}
    internal: true
```

`via` supplies the upstream base URL, the path-prefix allowlist and the credential. `path` is a template below that base URL: `{name}` is the call's string argument `name`, split on `/` with each segment percent-encoded (only RFC 3986 unreserved bytes pass, so a value cannot add a query or an encoded slash, and a `.` or `..` segment is refused); `{$name}` is the file's base name. A template starts with `/` and holds no query or fragment. A header has exactly one of `value` (fixed) and `argument` (that string argument of the call, sent only when the call has it); `unlessArgument` suppresses the header when the call has that argument. A rule may not set `Authorization`, `Proxy-Authorization`, `x-api-key`, `Host`, `Content-Length` or the hop-by-hop headers. Compile and API admission refuse a revision whose rule is malformed, whose `via` is not an `http` grant of the same agent, whose tool is outside the grant's `tools` when that is set, or that gives one tool two rules for one direction, with reason `FileRuleInvalid`. The rules ride `IssuedGrant::Mcp.files` in the grants file; a file without the field reads as no rules.

**`internal` http grants.** `http.internal: true` marks a grant that exists only for file rules: it is minted and recorded like any `http` grant, but gets no `DAIMYO_HTTP_<NAME>_URL` and no route on port 15004 (a request for its name is `403`), so the only way to its upstream and credential is a policy-gated tool call. A `via` may also name an ordinary `http` grant.

**A call.** For a single `tools/call` on a grant with rules, the sidecar first runs everything a forwarded call passes, unchanged: the replay guard (§8.7), the allowlist, the policy decision, the approval when the decision is `ask`, and the audit (§9.4). Then:

- **Upload.** When the rule's `argument` is exactly the object `{"$file": "<path>"}`, the call is not forwarded. The sidecar opens the file, builds the URL from the template and the call's other arguments, checks it against the `via` grant's `pathPrefixes` exactly as port 15004 would, applies that grant's credential, and streams the file as the request body with its `Content-Length`; the file is never held in memory. `Content-Type` is `application/octet-stream` unless a rule header sets it. The answer is an ordinary tool result whose one text block is a compact JSON object: `{path, bytes, status, response?}`, `response` being the upstream's answer bounded to 16 KiB, as JSON when it is JSON and as text otherwise. An upstream status outside 2xx is the same object with `error` in plain words and `isError: true`: 412 says the remote file already exists or changed since the version the call named, 409 that the parent folder does not exist. A redirect is not followed. When the argument is anything else — a string of text — the call is forwarded untouched.
- **Download.** When the arguments hold a string `"$out"` and the tool has a download rule, the call is not forwarded. The sidecar GETs the templated URL through the `via` grant and streams the body into a temporary file beside the destination, renamed over it on success and removed on any failure, so the destination is replaced whole or not at all. Missing parent directories are created only once the upstream has answered 2xx. The answer is `{path, bytes, sha256, contentType?}`. Without `$out` the call is forwarded untouched.
- **Refusals.** A `{"$file": …}` value in an argument no rule names, a `$file` object with other members or a non-string path, a `$out` on a tool without a download rule, and a call with both, are answered with JSON-RPC `-32602` naming the tool and argument, and never forwarded: the server would not understand them, and a model told nothing would believe the file had moved. A JSON-RPC batch carrying any of these, or a brokered call, is refused whole with `-32600` (`file arguments ($file, $out) are not supported in a batch`); these two checks need no credential and are made before the policy decision, so nobody is asked to approve a call that cannot run. A failure after the decision — the file is missing, the path leaves its root, the remote path is outside the grant's prefixes, the upstream is unreachable — is a tool result with `isError: true` and `{error}`, which a model can read and correct.
- **Limits.** One file is at most 1 GiB and one transfer at most 5 minutes, as for a file input (§11c.2, §17).

**Paths.** A path resolves inside exactly one root: `/workspace` (a relative path, or an absolute one under `/workspace`), or one of the agent's mounts for a path under `/mnt/<name>` (§11c.4). Anything else is refused. In its root a path may hold no `..` segment; its symlinks are resolved and the result must still be inside that same root, so a link from the workspace into a mount, or into the sidecar's own filesystem, is refused; an upload's target must be a regular file, and a download may not replace a directory. The sidecar then opens the path one component at a time relative to the open root directory without following links, so a component swapped for a symlink after the check cannot redirect it: the grants Secret is mounted in the same container, and nothing here may be made to read it. A `$out` into a read-only mount is refused before any request is made.

The workspace root is the sidecar's writable alias `/live-workspace` (§11c.2), which session pods and the pods of durable tasks have. A one-shot task that is not durable gives its sidecar no workspace mount at all: there a workspace path is refused with an error that says so, and only mount paths work. The sidecar learns the mounts from its own `DAIMYO_MOUNTS` (§13.3).

**Discovery.** Where the sidecar already rewrites `tools/list` answers (JSON and SSE, §9.1), it advertises the convention on the tools with rules: the upload argument's schema becomes `anyOf` of what the server declared and `{"type": "object", "properties": {"$file": {"type": "string"}}, "required": ["$file"], "additionalProperties": false}`, with the description extended by "or a workspace file, passed as {"$file": "<path>"}: its bytes are sent directly and never pass through the model"; a tool with a download rule gains an optional string property `$out`, "save the file's exact bytes to this workspace path instead of returning its content". A grant with rules therefore has its `tools/list` answers inspected even with no allowlist and no policy block, under the same 4 MiB bound; a grant without rules is unaffected, and a list nothing changed in is still relayed byte for byte.

**Durability.** A brokered call is not journaled by the sidecar; like a forwarded call it is the agent's `tool_call` and `tool_result` events that record it. On a resumed pod the replay guard sees the retried call before the file rules do and decides it by the tool's annotations (§8.7): an upload whose tool is not known to be read-only or idempotent is answered `tool_interrupted` and not sent again, a download through a tool the server marks `readOnlyHint` is run again. A download interrupted by the loss of the pod leaves at most a `.daimyo-file-*.tmp` file, never a partial destination.

**The `tool` command.** The omp harness images carry `tool` on `PATH` (`sdk/typescript/daimyo-agent-sdk/src/tool.ts`, run by bun): `tool list [GRANT]`, `tool describe GRANT TOOL`, and `tool call GRANT TOOL [key=value]… [--args JSON] [--to PATH] [--save FIELD=PATH] [--out DIR] [--timeout SEC]`, an MCP client over `DAIMYO_MCP_SERVERS`, so its calls pass the same sidecar checks as the harness's. `key=@path` sends `{"$file": "<absolute path>"}` when the listed schema of that argument offers the `$file` shape and the file's text otherwise; `key=b64@path` sends base64 inline for small files; `--to PATH` sets `$out` and is an error on a tool that does not offer it. `tool list` names the mounts when `DAIMYO_MOUNTS` is set.

**Molecule.** A wasm run has no sidecar and takes no `http` grant (SPEC-0003 §10), so a rule's `via` can never resolve there: such a revision does not compile.

## 10. Sandboxes

A sandbox is a Kata pod for executing commands and transferring files on behalf of an owner whose own loop runs elsewhere.

| Owner | Example | Lifetime rule |
|---|---|---|
| Task | Siege running a reproduction script | Deleted when the owning task ends; TTL ≤ task deadline + the cancel grace (§8.5), so the deadline cancels the task before its sandbox expires |
| Session | An agent using a sandbox across conversation turns | Deleted when the session closes, not when a turn ends or the session goes cold; TTL ≤ session `expires_at` + the cancel grace (§8.5) |
| External principal | Colony (later) | Its own TTL; survives the owner's restarts; reattached by ID |

### 10.1 API

| Method | Path | Behavior |
|---|---|---|
| `POST` | `/v1/orgs/{org}/sandboxes` | Body `{class, image?, ttl, labels}`; returns `{id, state, class, image, owner, expiresAt, labels}` where `image` is the image the pod runs. Idempotent on `Idempotency-Key`: a repeat with the same body (class, image, TTL and labels) returns the existing sandbox, a repeat with a different body is refused with `idempotency-key-reused` (422, §8.2). The TTL is clamped to min(class `maxTtl`, 24 h) and, for a task owner, to the task's deadline plus the cancel grace (§8.5). A class that does not exist answers `not-found` (404, `sandbox class <class> does not exist`); a `SandboxClass` whose `maxTtl` exceeds 24 h, whose `workspace` exceeds 20 GiB, or whose `defaultTtl` exceeds its `maxTtl` is not Ready (reason `LimitExceeded`, §17), answers `not-found` (404, `sandbox class <class> is not ready`) and cannot be created from. Image selection: a `SandboxClass` sets exactly one of `image` (a fixed image pinned to a digest) and `imageRepository` (a repository reference with no tag or digest, or such a reference followed by `/`, a path prefix); the CRD's `x-kubernetes-validations` rule rejects a spec setting both or neither, and the controller mirrors such a class (or one whose `imageRepository` is not a repository reference) as not Ready (reason `ImageRepositoryInvalid`; a fixed `image` that is not a digest is `ImageNotDigest`). A class with `imageRepository` is Ready when it is a repository reference or a prefix. For a repository class the create's `image` is REQUIRED and must be `<repository>@sha256:<64 hex>` with the repository equal to `imageRepository`, or, when `imageRepository` ends in `/`, strictly under it on a path boundary (`registry.example/team/` admits `registry.example/team/app/ci`, not `registry.example/team-x/ci`), so one class can serve every repository of a team; for a fixed-image class the create's `image` must be absent. Any other combination — a repository class without an image, an image from a repository the class does not admit, an image that is not a strict digest reference, or any image named for a fixed-image class — answers `image-not-allowed` (400) |
| `GET` | `/v1/sandboxes/{id}` | State, class, image, owner, expiry, and `message` once a sandbox has failed; answers in every state, so a deleted sandbox reads back with state `deleted` |
| `POST` | `/v1/sandboxes/{id}/exec` | Body `{command: [..], cwd, env, timeoutSeconds, stdin: bool}`; response is an SSE stream of `stdout`, `stderr`, `exit` events whose data also names the kind (`{"type": "stdout", "data": …}`; `exit` carries `exitCode` and `timedOut`). With `Content-Type: application/octet-stream` the body streams as the command's stdin and the command comes from the query: `command` repeated once per argument, in order (`?command=wc&command=-l`), plus optional `cwd` and `timeoutSeconds` |
| `GET`/`PUT` | `/v1/sandboxes/{id}/files/{path}` | Read or write one file, paths relative to `/workspace`, `..` and absolute paths rejected; PUT creates parent directories and streams at most 1 GiB (§17). An oversized Content-Length is refused with 413 before the handler; a streaming body that crosses the cap fails mid-write with the existing `unavailable` problem (503), and may leave a partial file. Success is 200 with `{}` |
| `PUT`/`GET` | `/v1/sandboxes/{id}/archive?path=` | Upload or download a tar stream into or from a directory; an upload `tar` cannot extract is `invalid-input` (422) |
| `DELETE` | `/v1/sandboxes/{id}` | Deletes a `ready` or `failed` sandbox: its pod, if one is left, is removed and the sandbox moves to `deleted`. Any other state is `conflict` (409) |

The owner is taken from the caller: a task token gives `owner_kind = task`, a session token gives `owner_kind = session`, and a user or service gives `owner_kind = principal`. A session-owned sandbox's TTL is also clamped to the session's `expires_at` plus the cancel grace (§8.5); it survives turns and cooling, but is deleted on session close. Its owner id is the session id, never a turn's task id.

Implementation: pods in `<org>-tasks` with `runtimeClassName: kata`, the class image, command `sleep infinity`, no credentials, no service-account token, `activeDeadlineSeconds` = TTL. Exec and archive transfer use the Kubernetes `pods/exec` API with stdin streaming (`tar -x`/`tar -c` for archives). The pod name derives from the sandbox id and is recorded with the row before the pod is created. A reaper under its own advisory lock (D17) deletes expired sandboxes and every pod labelled `daimyo.shdr.ch/sandbox=<id>` whose row is missing or `deleted`, so a replica dying mid-create leaks no pod. The same pass checks each `ready` sandbox's pod, and each `creating` one older than twice the 120 s start timeout, in one listing per org. A `creating` swarm pod with a recorded start is left to that start ([workspace queue](2026-12-23-workspace-queue-design.md)): it may wait with no pod. A pod that is gone, or has finished (a preempted or evicted pod ends `Failed`), moves its sandbox to `failed` with the message `the sandbox pod was lost (<reason>)`, where `<reason>` is `pod not found` or the pod's status reason (such as `Evicted`), and what is left of the pod is removed. An exec, file or archive call that fails is checked the same way and answers `conflict` (409) with that message. A `failed` sandbox holds no `concurrentSandboxes` slot; `creating`, `ready` and `deleting` sandboxes hold one. A sandbox that fails when its pod cannot start has its pod removed too, so a failed sandbox keeps only its row until it expires or is deleted.

A `creating` sandbox that outlives its launch by a margin (the 120 s start timeout plus a minute) belongs to a create no live process owns: a launch fails its own row at that timeout, so only a replica that died, or a launch task that died with it, leaves one behind. The reaper resolves each such row in one listing per org: a pod that is running makes the sandbox `ready`, so it can be used and deleted again, and a pod that is gone, finished or still pending fails it through the launch's failure path, which removes the pod. This runs before the lost-pod check, which keeps its twice-the-timeout `creating` check as the backstop for a sweep that failed; both run under the reaper's lock, so two replicas never race.

Quota refusals return `quota-exceeded` with `retry_after` so callers can wait (the pattern Colony's `SANDBOX_QUOTA_EXHAUSTED` marker uses today).

### 10.2 Classes in v1

| Class | Image | Use |
|---|---|---|
| `shell` | Debian slim with git, curl, bash, Bun, Node, Python | General scripts |
| `browser` | `shell` + Playwright with Chromium | Siege's browser reproductions |

### 10.3 Git through the server proxy

A sandbox still holds no credentials. When a task or session runs an exec, the exec's environment gets a git config entry (`GIT_CONFIG_COUNT`/`GIT_CONFIG_KEY_<n>`/`GIT_CONFIG_VALUE_<n>`) setting `http.<proxy base>.extraHeader` to an exec-scoped bearer token, plus `DAIMYO_GIT_URL`. The token is signed by the org's task-token key with `aud: daimyo-git` and `purpose: git-proxy`, names the workload, the sandbox and the exec, and expires with the exec's timeout plus 30 s. `daimyo-server` serves `/v1/git/<repo>.git/{info/refs,git-upload-pack,git-receive-pack}` on a git-only listener (port 8082, nothing else served there; the API listener does not serve it): it verifies the token, reads the workload's live git grants back from its sidecar, applies the sidecar's git rules (§9.1, decision 137), checks an optional lease fence bound with `gitFence` on the exec body, injects the grant's credential and streams both bodies to the forge. Off unless `[sandbox.gitProxy] enabled = true`; sandboxes need network egress to the proxy. Details: `docs/specs/2026-12-19-sandbox-git-proxy-design.md`.

## 11. Workflows

### 11.1 Model

A `Workflow` is a directed graph of steps with an input schema and optional triggers. A workflow run pins the `Workflow` generation it started with.

| Step type | Behavior |
|---|---|
| `agent` | Create a task of `agent.operation` with input from a CEL expression; complete when the task reaches a terminal state; output = task result |
| `approval` | Create an approval with a title, description, assignees (users or groups), a JSON Schema form, and allowed decisions; complete when resolved; output = `{decision, values, resolvedBy}` |
| `waitEvent` | Wait for a CloudEvent on a subject matching a CEL filter; output = the event |
| `timer` | Wait for a duration or until a timestamp |
| `condition` | Evaluate CEL; choose the `then` or `else` branch |
| `parallel` | Run branches concurrently; complete when all complete |
| `map` | Run a sub-graph for each element of a CEL list, with `maxConcurrency` |
| `loop` | Repeat a sub-graph while a CEL condition holds, up to `maxIterations` |
| `workflow` | Start another workflow and wait for it |

Every step has `timeout`, optional `retry` (`maxAttempts`, `backoff`; default no retry for `agent` steps, D14), and optional `onFailure` (a compensation step). A workflow run fails when a step fails after retries and has no `onFailure`, or when its own `timeout` expires.

CEL scope: `input`, `steps.<id>.output`, `steps.<id>.state`, `item` and `index` inside `map`, `iteration` inside `loop`, `event` inside triggers and `waitEvent` filters.

### 11.2 Example: attack staging after a deploy

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Workflow
metadata: { name: staging-attack, namespace: org-seven30 }
spec:
  project: siege
  input:
    schema: { type: object, required: [product, stagingUrl, sha], properties: { product: {type: string}, stagingUrl: {type: string}, sha: {type: string} } }
  triggers:
    - subject: daimyo.seven30.ext.ci
      filter: 'event.data.status == "smoke_passed"'
      input: '{"product": event.data.product, "stagingUrl": event.data.url, "sha": event.data.sha}'
  timeout: 6h
  steps:
    - id: attack
      agent: { agent: siege, operation: attack, input: '{"stagingUrl": input.stagingUrl, "repo": "seven30/" + input.product, "sha": input.sha}' }
      timeout: 2h
    - id: triage
      map:
        items: 'steps.attack.output.findings'
        maxConcurrency: 5
        steps:
          - id: review
            approval:
              title: '"Siege finding: " + item.title'
              assignees: ["group:seven30-developer"]
              form: { $ref: "configmap://siege-schemas/triage.form.json" }
              decisions: [accept, reject]
            timeout: 72h
          - id: file
            condition: 'steps.review.output.decision == "accept"'
            then:
              - id: issue
                agent: { agent: siege, operation: file-issue, input: '{"finding": item, "notes": steps.review.output.values.notes}' }
```

### 11.3 Execution

The workflow engine advances a workflow run only inside PostgreSQL transactions: each step start or completion updates `workflow_steps`, appends an event, and inserts into `outbox`. Timers live in `timers`; event waits live in `event_waits` and are matched by the trigger consumer (§12.3). A crash at any point resumes from the last committed step state; steps already started are reconciled against their task, approval, or timer rather than restarted.

Workflow start admission refuses a mirrored current generation that is invalid or not ready with `conflict` (409), detail `workflow <name> is not ready: <reason>`. The controller stores its validation failures with the spec and generation atomically, including unresolved ConfigMap references; a stale valid generation cannot clear a newer failure. A successful reconciliation clears the failure. API, MCP, triggers and schedules share this admission.

### 11.4 Approvals

Approvals are listed and resolved through the API (`GET /v1/approvals?assignee=me`, `POST /v1/approvals/{id}:resolve`), `daimyoctl`, and MCP. Resolution is validated against the task's form schema and allowed decisions and requires `approval::resolve`. Expiry (the step timeout) resolves the task as `expired`, and the step fails unless the workflow handles it.

A `POST /v1/approvals/{id}` without the `:resolve` action is a `404` whose detail names the unknown action (`unknown action; use :resolve`); it does not say the approval is missing, because the approval may exist.

### 11.5 Script workflows (M8)

A **script workflow** is orchestration written as code instead of a graph: a TypeScript module, written by a person or by an agent for the task at hand, that fans out to many agent tasks, cross-checks results, and returns one output. It complements graph workflows (§11.1): graphs suit fixed, audited processes; scripts suit one-off or repeated fan-out work (audits, migrations, research with adversarial verification).

- **Definition.** `Workflow.spec.script: {source: <inline TypeScript> | {configMap, key}, phases?: [names]}` instead of `steps`; `input.schema`, `triggers`, `schedules` (§12.6), and `timeout` work as for graph workflows. An ad-hoc script is submitted with `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` (body `{source, input, name?}`) or MCP `workflow_run_script`; `:save` stores a run's script as a named `Workflow` so it reruns as `daimyoctl workflows start <name> --input …`.
- **Ownership.** A `:run` or `:save` workflow row records origin `api` and the built-in runner's agent row records `platform`; only a mirrored CR (origin `crd`) is removed when its CR is gone, so a config relist never drops a run's workflow or the runner.
- **Runtime.** The script runs as a `job` operation of the built-in `workflow-runner` agent (Bun, in its own Kata VM like any task), inside the workflow run's identity. It sees only the SDK globals: `input`, `agent(ref, input, opts) → Promise<result>` (opts: `endpoint`, `timeout`, `key`), `parallel(thunks, {concurrency})`, `approval({title, assignees, form, decisions}) → {decision, values}`, `waitEvent({type, subject, filter?, timeout?, key?}) → event` (Python: `await wait_event({...})`), `sleep(duration)`, `phase(name, fn)`, `log(event)`, and `fail(reason)`. Subject is required; type matches the CloudEvent type and filter is CEL over `event`. No network beyond the sidecar's Daimyo API grant; no filesystem persistence.
- **Durability.** Every `agent`, `approval`, `waitEvent`, and `sleep` call gets a deterministic key `<workflow_run_id>/<phase path>/<call index>` (or the caller's `key`), passed as the idempotency key of the task/approval/event wait/timer it creates. Event waits use the graph engine's durable `event_waits` subscription rows, return the matched event on replay, and fail when their optional timeout expires. If the runner VM dies, the engine restarts the script; already-finished calls return their stored results immediately and in-flight ones are re-attached, so no agent runs twice. Scripts must be deterministic apart from these calls (`Date.now()`/`Math.random()` are seeded per workflow run).
- **Observability.** Phases and calls are workflow-step rows (`step_path` = phase path + call index) and emit `daimyo.workflow.step.v1`, so `GET /v1/workflow-runs/{id}`, SSE, and `daimyoctl workflows watch <id>` show phases → calls → each task's events, with stop/restart of a single call.
- **Limits.** Max concurrent child tasks per script (`concurrency`, default 16; capped by org quotas), max calls per run 10,000, script source ≤ 256 KiB, run timeout per §17.
- **Authorization.** `workflow::start` to run or save; each child call is an `agent::invoke` by the workflow run's principal with `act` = the script run (§7.3), so Cedar and budgets apply per child.

Decisions recorded while building M8, where §11.5 left the mechanism open:

- **One body.** A workflow has exactly one of `steps` and `script`; neither and both are `WorkflowInvalid`. `script.source` is inline TypeScript or Python (`{code}`) or a ConfigMap key (`{configMap, key}`), resolved into the mirrored spec the way approval forms are, so the engine never reads Kubernetes. `script.language` is `typescript` (default) or `python`; both runtimes ship in the `workflow-runner` image. `script.phases` names the phases the script may enter; a `phase()` outside that list fails the run. `script.concurrency` defaults to 16.
- **The runner is one step.** A script run is an ordinary workflow run whose only graph step is the built-in `workflow-runner` `job`. The runner drives the script and reports each `agent`, `approval`, `waitEvent`, and `sleep` call to the engine, which records it as a workflow-step row through the same insert, complete, approval, event wait, and timer paths the graph engine uses (§11.3) — the script runtime does not have its own step store. `step_path` is `<phase path>/<call index>` (the phase path is `.` outside any phase) and `attempt` is 1; a caller's `key` replaces the call index. A second call that resolves to a key already used by a different call is `invalid-input` (`script-key-reused`), so a non-deterministic script cannot silently alias two calls.
- **Replay.** The runner re-executes the script from the top after a crash. A call whose step already succeeded returns its stored output without creating anything; a call still running re-attaches to its task, approval, event subscription, or timer. `Date.now()` and `Math.random()` are seeded from the workflow run id and the run's start time, so the replay takes the same branches and reaches the same keys. The script clock starts at the run's start time and moves only to the completion times the engine recorded for finished calls, which each call's reply carries as `completedAt`; it never follows the host clock, so a replay reads the same values. Every read of the clock is the script clock: `Date.now()` and a no-argument `new Date()` in TypeScript; `time.time()`, `datetime.datetime.now()`, `datetime.datetime.utcnow()`, `datetime.datetime.today()`, and `datetime.date.today()` in Python. Arguments the script passes to `Date` or `datetime` (a timestamp, a date string, a timezone) are read as given. The TypeScript runner replaces the `Date` global for the run's duration with a proxy that forwards every other construction, `Date.prototype`, and the statics to the host's `Date`. The Python runner installs a `datetime` module whose clock reads use the script clock in its own globals and in `sys.modules` for the runner process, so `import datetime` and `from datetime import datetime` both see it. Waits and polls pace on the host clock. Inside `parallel()`, a branch's reads depend on the order its calls finish.
- **Transient failures.** A runner's report or poll that fails to connect, or is answered `5xx` or `429`, is retried with capped exponential backoff until a budget of five minutes is spent; a repeated call is safe, since the engine answers it from its record. Any other `4xx`, and `409` (the run ended), is not retried.
- **Ad hoc.** `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` stores the script as a `Workflow` named `script-<ulid>` (the ULID lowercased, so the name is a DNS label) or the body's `name`, and starts it, returning the workflow run. A name must be a DNS label (1–63 characters: lowercase letters, digits and hyphens, starting with a letter, not ending in a hyphen); anything else is `invalid-input` (422) and creates nothing. A name already in use is `conflict` (409). `:save` copies a run's script onto a caller-chosen workflow name under the same rules, so it reruns with `workflows start`. `:save` is scoped to the URL's org and project: authorization is checked on that target, and a run that belongs to another project is `invalid-input` (422). `:save` never replaces a workflow: there is no overwrite option, so a name in use is always 409 (a saved workflow is replaced only by its `Workflow` CR). Both require `workflow::start`. MCP `workflow_run_script` defaults `input` to `{}` as REST does; MCP `workflow_save` takes `org` and `project` as REST does. `daimyoctl workflows watch <id>` follows the run's SSE until it ends.
- **Ad hoc retries.** A `:run` retried with the same `Idempotency-Key` returns the run that key started, before the name is checked, so a name the first attempt took is not a `conflict` on the retry (the script is not stored again).
- **Built-in runner.** The runner is the platform agent `workflow-runner`, not an `Agent` object: its image is `[harness.images].workflow-runner` (pinned by digest, like a harness image), it has one `job` operation and no grants, and it needs no attestation. Every project resolves to it, so a script needs no Agent CR; an `Agent` may not take the name (`ReservedAgentName`), and a server without the image fails script runs with `the workflow-runner image is not configured`.
- **Result and failure.** The script's return value is the run's output and must be a JSON object. Any other value, including none, fails the run with `the script must return a JSON object, not <kind>` (`<kind>` is `null`, `an array`, or the JSON type). A script's `fail(reason)` or thrown error fails the run with that message as the run's `failure`, on the run's `daimyo.workflow.run.v1` event and on the runner step; a failed runner task that recorded no message fails the run `workflow-runner <state>`. A runner whose run is canceled under it (the engine answers a call `409`, the run being terminal) ends its runner task `canceled`, not `failed`. A call the engine rejects (for example a key reused by a different call, `invalid-input` `script-key-reused`) or a phase outside `script.phases` (`phase-not-allowed`) fails the run with `<class>: <reason>: <detail>`, class and reason first. The engine's failure enum has no script classes, so the class rides in the failure message, not in a separate field.

## 11a. Sessions

### 11a.1 Model

A **session** is one long-lived instance of an agent that a principal converses with. A task is a one-shot instance (one input, one result); a session spans many **turns**, and every turn is a task with `tasks.session_id` set, so turns reuse admission, authorization, quotas, budgets, events, the ledger, the archive, and idempotency unchanged. An agent can have many sessions; sessions never share state.

Session fields: `id` (ULID), org, project, agent, `revision` (pinned at creation), owner principal, `state` (`hot`, `cold`, `closed`), `idle_ttl`, `max_lifetime`, `expires_at`, `workspace_ref` (S3 key of the latest saved workspace), `checkpoint` (the agent's last `checkpoint` event state), `next_turn`, `forked_from`, `forked_at_turn`, timestamps. A turn task stores its `turn`, `parent_turn`, `superseded_at` and `superseded_by` (§11a.7).

Agents opt in with `Agent.spec.sessions: {enabled: true, idleTtl, maxLifetime}`; operations stay one-shot tasks. A session is created against one operation (its *turn operation*), and every turn invokes that operation.

A session stays on the revision it started with until `POST /v1/sessions/{id}:upgrade` moves its pointer to the endpoint's current revision. A hot session finishes its running turn on the existing pod; before its next queued turn, the supervisor syncs memory, snapshots the workspace, retires that pod, and launches the selected revision with the saved workspace and conversation history. An unchanged revision never cycles the pod. The launched pod's revision is persisted separately from the session pointer so supervisor adoption preserves this boundary.

### 11a.2 Lifecycle

| State | What exists | Entered when |
|---|---|---|
| `hot` | One Kata pod (same shape as a task pod, §8.3) whose deadline is the session's `expires_at`; session grants held by its sidecar, minted for the session's own workload identity (`session:` token, `workload.kind = session`, §7.2, §9.4) rather than for any turn | A turn arrives for a `cold` session, the session is created, or `:warm` wakes a `cold` session |
| `cold` | Saved `/workspace` in the org bucket, `checkpoint`, transcript (the turns' events); no pod, no grants | No turn for `idle_ttl` while `hot`, or evicted as the least-recently-used idle `hot` session when a new or resumed session needs its hot slot at the org limit (§11a.5) |
| `closed` | Transcript and last workspace retained per §17 archive retention | `:close`, `max_lifetime` reached, or owner deleted |

Session pods still use the deterministic name `task-<id>`, where `<id>` is the session id, along with `task-<id>-grants` and the corresponding config ConfigMap. Like `DAIMYO_TASK_ID` (§13.3), this is a remaining naming overload, not a task identity: server-side identity comes from the explicit workload kind and id.

- **Hot turns** are A2A `message/stream` calls to the session's pod with `contextId` = session id. The first turn's files are fetched by the `fetch_inputs` init container before the agent starts. For later turns on the same hot pod, files are delivered before the turn through the sidecar's internal HTTP endpoint; each file is staged and atomically replaces its destination. If the endpoint is unsupported (for example, by an older sidecar), delivery falls back to restarting the pod and using the init-container path. File-fetch failures follow §11c.2; restart only if the pod is unusable.
- **Hot harness state**: the runner keys live CLI processes by the Daimyo session id. A turn ends at Claude's `result` or omp's RPC `agent_end`, not at process exit. Only one-shot Claude runs retain the 5 s post-result exit safety; a persistent process is expected to stay up. A process crash fails the in-flight turn clearly; a turn deadline kills a wedged process and fails that turn. The next turn starts a new process and resumes the saved native conversation: Claude `--resume <session id>` or omp `--resume <session file>`. Native ids/file paths are recorded in the existing `/workspace/.daimyo/harness/sessions.json` as soon as reported; native transcripts remain under the same workspace directory. Cold restore and journal restore are the only persistence paths, with no new store; a resumed turn without a stored id replays `history` in its prompt. SIGTERM drains the agent's in-flight turn's final events before shutting down the CLI processes and HTTP listener.
  The SDK's `Agent.onShutdown(callback)` registers harness cleanup; `await agent.shutdown()` provides the same draining lifecycle to embedders and tests without installing signal handlers. `serve()` alone installs SIGTERM/SIGINT handlers.
  Discarding a live CLI sends SIGTERM first and escalates to SIGKILL after 10 s; a replacement waits for the old child's close before opening its native transcript, so shutdown/respawn do not race pending writes.
- **Going cold**: the engine records the `last_activity_at` value used for its idle/eviction decision, then asks the sidecar (`POST 127.0.0.1:15000/snapshot` with a presigned PUT URL valid for 10 minutes) to tar `/workspace` and upload it to `sessions/<project>/<agent>/<session_id>/workspace-<n>.tar.zst`. In one transaction it locks session state, aborts cooling if a turn is pending or `last_activity_at` advanced past that decision value, otherwise transitions `hot` to `cold`, clears the eviction stamp, moves `pod_handle` to the durable `retiring_pod_handle` cleanup intent and emits the cold event **without releasing the lease**. An abort keeps the original pod and its grants intact, including file PUTs made after the snapshot; it does not relaunch. After the cold commit, the engine deletes the old pod and revokes its grants, clears the retiring handle only when both succeeded, then releases the lease even if cleanup failed (failures are logged and the retiring handle remains for recovery). Lease renewal continues through cleanup: a concurrent message or warm may admit the row hot, but cannot expose the dying pod to workspace requests or launch a replacement. `claim_hot` requires a missing or expired lease and no retiring handle; an expired-lease cleanup claim instead recovers retiring pods in every session state, including `cold` and a concurrently warmed `hot` row, and completes old-pod teardown and grant revocation before hot supervision can launch again. Thus a supervisor crash after the cold commit does not lose the old pod or leak its grants, and cleanup cannot revoke a replacement's grants. No standing credential is involved; the sidecar mounts `/workspace` read-only for snapshotting. Every snapshot is bounded by `[launcher] snapshotTimeoutSecs` (default 120 s) and counted in `session_snapshots_total{org,outcome}` (`saved`, `failed`, `timed_out`); going cold retries a snapshot that did not save.
  Sidecar archive and file payloads spool to disk where a length is needed and stream through bounded buffers, keeping transfer memory independent of workspace or object size rather than collecting the full payload. Snapshot presigned PUTs stream the packed archive with an explicit `Content-Length`, not chunked transfer encoding, preserving the signed request's framing.
  Both hot and retiring claims exclude session IDs still held by this replica's supervisors, so a warmed row whose cleanup released its lease is claimed after its old supervisor joins, never leased without supervision. Supervisor completion wakes local claim discovery; transactional work notifications and the configurable polling backstop cover other replicas and missed notifications.
- **Cleanup retries**: when adopting an interrupted retiring-pod cleanup fails, the engine retains lease ownership for its normal owner-guarded retry backoff; it cannot launch a replacement until cleanup succeeds. A pod-loss path with no live handle has nothing to retire: it settles spend and revokes the old grants while the session is still hot, then decides cold under the row lock. A cleanup failure or crash therefore leaves a hot, claimable row for retry rather than committing cold with unrecoverable grant cleanup.
- **Eviction (LRU)**: when a session create or a cold resume needs a hot slot and the org is at its concurrent-hot-session limit (§11a.5), admission puts the least-recently-used *idle* hot session of the same org to sleep instead of rejecting: idle means no turn running and none queued, and least-recently-used is the oldest `last_activity_at`. The victim goes through the ordinary going-cold path above — workspace saved, pod deleted, grants revoked, transcript and checkpoint kept — so a later message resumes it cold. Admission stamps the victim (`sessions.evict_requested_at`) in its own transaction under a per-org admission lock: the stamp stops the victim counting toward the limit at once and is never chosen twice, so two admissions racing at the limit evict distinct victims and never over-admit. The transaction marks a `w:sessions` wake, published over NATS after commit. The victim's supervisor — which holds its lease on whichever replica claimed it — wakes and reloads the authoritative row, sees the stamp, and goes cold through the same snapshot/teardown path; the configurable backstop covers a missed wake. A message that reaches the victim while it is going to sleep is never stranded: queued before the cold transition, the session re-admits itself under its row lock — the stamp is cleared and, at the limit, another idle session is evicted in its place (counted `result: "canceled"`, with no extra session event) — and the turn runs on the still-up (or a relaunched) pod; when no other session can be evicted, the stamp stays, the turn is still served, and the session goes cold after it; queued after the cold transition, it finds the session `cold` and warms it again. The victim's session log carries a `daimyo.session.v1` event with `state: "cold"` and `reason: "evicted"` (an idle timeout's cold event carries `reason: null`), and each eviction counts in `session_evictions_total{org}`. Only when every hot session is busy (a turn running or queued, or already being evicted) does the create or resume keep the `quota-exceeded` rejection (`limit: "sessions"`).
- **Snapshot failure during cooling**: any snapshot failure, including bucket lookup or PUT presigning before sidecar exec, leaves the session hot with its live pod and grants intact and retries on the unchanged owner-guarded exponential backoff. An eviction-stamped session keeps its stamp across repeated failures and remains excluded from the concurrent-session admission count even though its pod is still hot; the quota therefore does not bound the actual hot-pod count while eviction snapshots keep failing. No cap on these pending evictions is currently enforced.
- **Closing**: `:close` commits `closed` and the canceled turns and returns; the save, the pod deletion and the grant revocation run in the background. A save that fails or times out is logged and counted, and the pod is deleted anyway.
- **Cold resume**: the launcher adds an init container (the sidecar image, `daimyo-sidecar restore`) that downloads the latest workspace through a presigned GET URL into `/workspace` before the agent starts. The first turn after a resume carries `session.resumed = true`, the last `checkpoint`, and the transcript `history`.
- **Broken journal restore.** A nonzero workspace-restore init exit is classified separately from capacity/readiness failures, including the previous exit retained during Kubernetes backoff. A failed `restore-journal` can be bypassed only by the latest complete snapshot whose recorded journal position covers the current committed manifest. The position includes the last event sequence and the state generation/increment count, so a state-only flush cannot be mistaken for unchanged recovery state. Snapshot exec samples the sidecar's committed position before packing and after upload; only equal non-null samples supply a watermark, stored atomically with and bound to that immutable workspace key. Unavailable samples and old snapshots prove nothing. The engine re-reads the manifest before launching one snapshot-only replacement; an older/missing watermark, a failed full-snapshot restore, or a failed replacement ends waiting turns `failed` (`start`) with the restore detail, takes the session `cold`, and stops retries for that attempt. Saved workspace and journal objects remain intact; a subsequent message or `:warm` may deliberately try again. Bypass is logged with the failed restore and snapshot key; `session_restore_failures_total{org,outcome}` records `snapshot_fallback` or `cold`.
  Coverage also binds the base archive's content hash and ordered SHA-256 fingerprints of every state object (including object key, archive hash and deletion metadata). The current state ancestry must be a prefix of the snapshot's ancestry; numeric counters alone never establish coverage. Different base content, divergent increments, or legacy watermarks with no lineage are incomparable and refuse fallback, including after a journal generation counter resets.
- **Warming without a message**: `POST /v1/sessions/{id}:warm` (MCP `session_warm`) wakes a `cold` session without sending a message — a client calls it when the user opens a thread, so the resume overlaps reading and typing instead of the first message paying the cold start, and no dummy message pollutes the transcript. It is authorized as `session::use`, exactly like sending a message. A `cold` session moves to `hot` through the same hot-limit admission as a message (§11a.5) and its supervisor launches one pod with the usual workspace restore; no turn is queued and nothing is written to the transcript. The call answers `202` with the session view once a cold session is admitted, and `200` when the session was already `hot` (idempotent: a warm while a pod is starting launches no second pod, and a message that arrives while the warm-launched pod is still starting is served by that pod). A `closed` session answers `409`. The idle timer counts from the warm: a warmed session that receives no message goes `cold` again after its normal `idle_ttl`, so an opened-but-unused thread costs at most one idle TTL of pod time. Re-warming a `hot` session restarts its idle timer and launches nothing.
- **Crash during a turn**: an agent-reported failure ends the turn `failed` under §8.6; a vanished pod must be confirmed gone, not merely have a broken stream. A running turn with `durability.onLost: resume` and remaining per-turn budget resumes from the journal under §8.7 before any queued turn. Otherwise the vanished pod ends its in-flight turns `lost` and, with no turn queued behind them, takes the session `cold` at once rather than leaving it `hot` until its idle window (D-K2-4); queued turns relaunch the pod instead. The next message restores the last committed journal state chain, or the last saved workspace when no journal chain exists. Work not committed to the journal or saved workspace is lost; workspace snapshots happen on going cold and on close. Every turn's end restarts the idle timer (`last_activity_at`): the window runs from the turn's end, not from its queueing, so a turn that runs past `idle_ttl` does not make its session cold the moment it ends (E-D4).
- **Agent exit**: a session pod whose agent container has exited is gone, whatever its exit code, even while its sidecar still runs: the kata backend's `locate` answers none, so the supervisor applies durable turn resume first when eligible (§8.7), otherwise the lost/cold behavior above (§8.5, E-D4).
- **Supervision**: one replica holds a session's lease (`sessions.lease_owner`, renewed every 10 s on its own clock, TTL 30 s), so a long turn, a pod start or a snapshot never lets it lapse. A supervisor that finds its lease taken stops without touching the turn; the adopter settles it. While the session is hot and idle (no turn in flight), the same heartbeat asks the backend whether the pod still exists. `locate` answering none is the vanished-pod path above: durable resume when a turn is eligible, otherwise the session goes `cold` at once (grants revoked, pod handle and retiring handle cleared) rather than staying `hot` on a dead handle until the next message or the idle window. A locate error is not a loss: it is logged and retried on the next heartbeat, and the session stays `hot`. A turn that starts while the watch runs is decided under the session lock, so it either keeps the session hot with a live pod or cold-resumes; a turn already in flight is unchanged and confirms a vanished pod itself. A connection error delivering a turn to the cached pod URL is the same question: `locate` answering none relaunches, and a turn the dead pod never accepted (no `a2a_task_id`) is put back in the queue and delivered on the new pod with the journal or saved workspace restored, instead of ending `lost`. Only a turn the dead pod accepted follows the lost or durable-resume rules. An agent that ends a turn `canceled` without being asked fails it (`agent_error`), as for a task.
- **Live-pod adoption**: a replacement supervisor finishes in-flight turns before queued turns. It resubscribes acknowledged turns, skips already-stored agent events from the current outcome attempt, and keeps the agent's verdict; it does not cancel or lose a turn merely because its former supervisor died. Unacknowledged delivery uses the stable message id and duplicate-delivery caveat in §8.5.
- Grants are minted once per pod launch with expiry = min(`expires_at`, now + 8 h); the model grant's `budgetUsd` applies per turn. They are renewed only when they lapse within 30 minutes and a new set would outlive them, so grants that already last as long as the session are never renewed: the new set replaces the pod's grants Secret (the sidecar re-reads the file), and the set it replaced is revoked once the kubelet has had time to deliver it (3 min). A relaunch after the pod is gone revokes the old pod's set once the new pod is ready.

### 11a.3 Turns and steering

- Messages for a session are queued and run in order; the next turn starts when the current one ends.
- A message with `interrupt: true` cancels the running turn (A2A `tasks/cancel`, §8.5) and runs next.
- The interrupted turn's context is kept, not discarded: the next turn continues the same conversation. A harness agent (§6.3) sends Claude's `control_request` interrupt or omp's RPC `abort`, then waits for the protocol's turn completion before the steer starts on the same process. If startup cannot yet be interrupted or no completion arrives within 5 s, it kills the process and the next turn resumes the saved native conversation. What the CLI persisted before it was stopped (the interrupted message and every completed step) remains in that context; the tool call it was stopped in has no result. On the first turn after an interrupt, the harness runner prepends a notice naming any tool calls that were left in flight with no result, warning that they did not complete and their effects are unknown.
- An agent may end a turn with A2A state `input-required`; the turn ends in task state `needs_review` with `blocked.reason = "awaiting_input"`, and the user's reply is the next turn.
- A harness agent (§6.3) ends a turn this way with the sidecar's built-in `ask_user` tool, served on the built-in `daimyo` MCP endpoint every task gets. Arguments: `question` (1–500 characters), optional `choices` (2–5 labels of at most 60 characters), optional `context` (at most 1,000 characters) and optional `on_behalf_of` (the agent whose question is relayed). One call per turn; a second is refused with `already asked this turn`. When a turn that called it ends normally, the runner reports `blocked` with the arguments as `details`; a turn that fails, is canceled or times out after asking ends in that state instead.
- Turn idempotency key: the client's `Idempotency-Key`, else the message id.

### 11a.4 Contract additions (§13)

`TaskMessage.task` gains an optional `session` object for session turns:

```json
"session": { "id": "01JA…", "turn": 7, "resumed": true,
             "checkpoint": { "label": "plan-drafted", "state": { } },
             "history": [ { "turn": 6, "role": "user", "input": { } }, { "turn": 6, "role": "agent", "result": { } } ] }
```

`history` is sent only when `resumed` is true and is capped at 256 KiB (oldest turns dropped first). Agents that do not opt in never see `session`. Both SDKs expose `ctx.session` and an `on_resume(checkpoint, history)` hook; the default hook keeps `history` available to the handler.

### 11a.5 Authorization and limits

Cedar actions `session::create`, `session::use` (send messages), `session::read`, `session::close`. Baseline: only the creating principal may use, read, or close a session; org policies may widen this. A turn belongs to its session: reading a turn task, its events or its artifacts also needs `session::read` on the session (acting on one, `session::use`); session and task listings leave out sessions the principal may not read; and a create that carries a first message (REST `message`, an A2A `contextId` with no session yet) is `session::use` as well as `session::create`. A `Task` principal may create sessions only on agents in its revision's `calls`. Concurrent `hot` sessions per org are capped by `Org.spec.quotas.concurrentSessions`; a turn that would make a session hot beyond the cap first evicts the least-recently-used idle hot session (§11a.2) and is rejected with `quota-exceeded` (`limit: "sessions"`) only when every hot session is busy or already being evicted.

**Workspace reads.** `GET /v1/sessions/{id}/files/{path}`, `GET /v1/sessions/{id}/files?path=&recursive=` and `GET /v1/sessions/{id}/archive?path=` read a session's `/workspace` read-only, authorized as `session::read` with the same owner rules as other session reads. Paths are relative to `/workspace`; `..` and absolute paths are rejected, a missing path is 404, and a directory where a file is required (or the reverse) is 422 — the same rules as the sandbox file routes (§10.1), which have no listing: the listing (`{path, type (file|dir|symlink), size, modified, target?}` entries; a symlink's file read is refused 422 as a non-regular file, and journal reads retain only the requested file, the requested directory's bodies, or listing metadata — never the whole workspace) is sessions-only. A `hot` session is read from its live pod (through `pods/exec`, as sandboxes are); a `cold` or `closed` session is read from its journal in the org bucket — the manifest's newest state chain (base plus increments, deletions applied) that `restore-journal` replays (§8.7) — without starting a pod. A hot session whose pod read fails falls back to the journal, except that a definitive live 404/422 stands. Every answer carries `X-Daimyo-Workspace-Source: live|journal`; a journal answer also carries `X-Daimyo-Workspace-Synced-At`, the manifest's last committed time. Journal reads can therefore lag the live workspace by at most the sync interval (at least every 5 s, §8.7).

**Launching workspace.** All four workspace routes wait for a `hot` session with no pod handle yet (after create, `:warm`, or a message resume), polling without holding a connection or row lock for up to 60 s (`EngineConfig.session_pod_wait`). Once the handle lands they serve the live pod; if the session leaves `hot`, the usual journal reads and cold/closed PUT conflicts apply. A bound that expires while still launching answers 503 `unavailable` with `retry_after: 1` and `Retry-After: 1`. With neither pod nor journal, the listing instead answers an empty journal-source listing with no synced-at time, and a single-file read remains 404: no file exists yet.

**Workspace writes.** `PUT /v1/sessions/{id}/files/{path}` streams into `/workspace/<path>` of a `hot` session's live pod `agent` container, authorized as `session::use` with the same owner rules as sending a message. It uses the read routes' relative-path rules (`..` and absolute paths rejected), creates missing parent directories, and restarts session activity (the idle timer) before writing. A `cold` session answers 409 `conflict` saying it is cold and to `POST /v1/sessions/{id}:warm` first; a `closed` session also answers 409. It never writes the journal directly: the next journal sync after the pod write persists the bytes. It shares the sandbox PUT's 1 GiB cap and response (200 with `{}`): oversized Content-Length is 413; a body that crosses the cap while streaming fails mid-write with 503 `unavailable` and may leave a partial file.

The PUT locks session state, re-admits a hot session stamped for eviction as `:warm` does, and commits the activity touch before streaming. Going cold records the activity value used for its decision before its snapshot and re-checks it under the same row lock before committing cold: if activity advanced, cooling aborts and keeps the live pod. After streaming, the PUT locks state again and returns 200 only if the session is still hot with the same pod handle; it touches activity again on success. If cooling committed or the pod changed during the upload, it returns 409 instructing the caller to warm and retry. Streaming does not pin the pod: an upload can overrun the idle timeout and be interrupted, so a 409 requires warm/retry rather than promising the bytes survived.

### 11a.6 Live output

Session supervisors publish `text_delta` hints on the org account's core NATS subject `daimyo.<org>.live.sessions.<session>`, never JetStream. The only payload is the flattened event with the supervisor-owned turn:

```json
{"type":"text_delta","turn":7,"msg":"message-1","block":0,"kind":"text","offset":0,"text":"Hello"}
```

`GET /v1/sessions/{id}/events` authorizes `session::read` before subscribing to that exact subject, and subscribes before its initial durable replay. It multiplexes the existing durable CloudEvent frames, which keep their session-wide SSE `id`, with `event: delta` frames carrying the payload above and no `id`, and sends an SSE keepalive comment (`: ping` followed by a blank line) every 15 seconds, which clients ignore and which therefore carries no `id`. `Last-Event-ID` applies only to durable frames; reconnect never replays deltas or pings. A live notification wakes the SSE select immediately. A stored event does too: the transaction that writes it marks a wake for the session, whether the row is a session event written directly or a task event of one of the session's turns. A turn's task event is announced on the session in the same transaction that stores it, because the session log copies turn events in only when it is read, and the stream re-reads only when it is woken; announcing the task alone would leave the session stream waiting on a wake nothing sends. The mark names the resource (`s:<session>` or `t:<task>`); when the writing connection returns to its pool after commit, the server publishes its marks in one core NATS message on the database's `daimyo.wake.<hash>` subject, and each replica holds a single subscription that fans the wake out to the streams open on it. The log stays the source of truth; the wake is a hint, so on wake the stream re-reads from its cursor. The wake leaves only after the commit that made the row visible to another replica, takes no database-wide lock (PostgreSQL `NOTIFY` serialized commits on one), and needs no per-stream database connection. A wake missed while that one subscription was reconnecting is caught by a 30-second backstop re-read, which is the only polling an idle stream does. Task event streams wake the same way; workflow run events are not stored in PostgreSQL (they live on the `WORKFLOWS` JetStream stream), so they keep tailing JetStream. The subscriber consumes from the standard bounded async-nats subscription buffer, not a separate API queue. A NATS failure or missed live frame does not change durable replay or the turn's outcome.

Live startup bounds subscription setup and the NATS flush together to 1 second, confirming the subscription before durable replay begins when successful. If either fails or the shared deadline expires, the API warns and continues with durable-only SSE and ping keepalives instead of rejecting the stream or delaying final events indefinitely.

After emitting or replaying a final `text` or `reasoning` event tagged with `msg` and `block`, the stream drops every queued or late delta with the same `(turn, msg, block)`, regardless of the delta's `kind`. Only final `text` and `reasoning` events establish these finalized triples; tool events do not. Clients apply the same rule and replace provisional content with the final durable event. Deltas can be lost anywhere along the live path. When the first observed fragment starts at a nonzero scalar offset, or a later fragment leaves a gap, the client shows a mid-message placeholder instead of inventing the missing prefix; the placeholder remains until the complete final event arrives. Durable replay is always authoritative, even when no live fragment was received.

The session supervisor also stamps `data.turn` on durable final `text` and `reasoning` CloudEvents, even when live publication is disabled, so final-block correlation survives replay. Live publishing is a direct core-NATS publish through the org's routed client. If its connection state is not `Connected` (including `Pending`), the supervisor drops the delta before building or serializing its live envelope, without buffering or retrying it. Connected publishes are bounded to 100 ms each; a publish error or timeout is warned about and ignored rather than failing the turn or creating a retry/outbox row. For one-shot tasks, `TextDelta` is discarded before relay, replay, event counting, or byte-limit checks.

### 11a.7 Rewind and branch

A session's transcript is a chain of turns, and a turn can be dropped, replaced or continued from as a new session. Two operations do it: **rewind** rewrites the active chain of the same session, and **branch** is the existing fork (§8.7) with an optional first message. Both keep the event log append-only (§12.1): nothing in `session_events` or `task_events` is deleted or renumbered, sequences stay monotone and are never reused, and an SSE stream open across a rewind keeps its cursor. `Last-Event-ID` resumes after the rewind exactly as after any other event: the rewind event takes the next session sequence, and a reconnect replays from there.

**Turns are stored, not counted.** A turn task carries its own `turn` number, assigned once from `sessions.next_turn` when the turn is queued and never reused, plus `parent_turn` (the active turn it follows; null for the first), `superseded_at` and `superseded_by` (the rewind that dropped it). `sessions.next_turn` only ever grows, so rewinding a five-turn session to turn 3 leaves turns 4 and 5 superseded and the next turn is 6 with `parentTurn: 3`. The transcript is the chain of turns whose `superseded_at` is null, walked by `parent_turn` from the earliest active turn. Existing rows are backfilled from the positional order those columns replace: turn `n` is the `n`th turn task of its session in queue order, `parent_turn` is `n - 1` (null for the first), and none are superseded. A fork's `next_turn` still starts at `atTurn + 1`, so a fork's own turns continue the parent's numbers as before.

`turn` and `parentTurn` are part of every view of a turn: the turn task view and the `pending` `daimyo.task.state.v1` a queued turn contributes to the session log (§14.1) both carry them (`parentTurn` null when the turn follows nothing).

**What a turn the agent saw is.** History — the `history` a resumed turn carries (§11a.4) and the transcript a fork replays — includes a turn only when the agent finished it: the turn reached `succeeded` or `needs_review`. A turn that ended `failed`, `lost` or `canceled` before any result was delivered, or that is still queued, is not a turn the agent saw and is left out; its task row and events stay. A rewind may still target it by its stored number, and superseding it drops it from the chain like any other turn.

**A fork of a fork keeps the lineage.** History and a fork's replayed transcript walk `forked_from` to the root, not just the immediate parent: every ancestor's active turns at or below the turn that child forked at, oldest ancestor first, then the session's own active turns. Turns an ancestor superseded stay superseded; the child never sees them.

#### Rewind

`POST /v1/sessions/{id}:rewind` makes turn `toTurn` the session's last active turn. The body is `{toTurn, message?, restore?, idempotencyKey?}`. `toTurn: 0` is the point before the first turn. Every active turn whose number is greater than `toTurn` becomes superseded by this rewind: `superseded_at` is set and `superseded_by` names the rewind. `toTurn` outside `0..=` the latest stored turn number is `invalid-input`.

The idempotency key is carried exactly as `:fork` carries it: the `Idempotency-Key` header, with the body's `idempotencyKey` accepted the same way the fork body accepts its key. A replay returns the first call's result — the session, and the queued turn when the first call queued one — and does not rewind again.

`restore` chooses what happens to the workspace:

- `both` (default) restores the workspace to its journal state at the end of `toTurn`, exactly as a fork at `atTurn = toTurn` restores its fork point (§8.7), and restarts the harness with the transcript up to `toTurn`. `toTurn: 0` restores the empty workspace from before the first turn.
- `conversation` cuts only the transcript. The workspace stays as it is and the restarted harness sees the shortened history against the current files.

The rewind is itself an appended `daimyo.session.v1` event (§12.1), not a new type. Its data keeps the session's current `state` and adds a `rewound` object naming every dropped turn together with the turn task that ran it, so a client holding its own copy of the log can hide exactly those events without recomputing the chain:

```json
{ "state": "hot", "session": "01JA…",
  "rewound": { "toTurn": 3, "restore": "both",
               "superseded": [ { "turn": 4, "task": "01JB…" },
                                { "turn": 5, "task": "01JC…" } ] } }
```

`superseded` lists the dropped turns in increasing turn order. A UI folds the log by hiding every turn named there; the event stays in the log forever, and a later rewind appends its own event rather than editing this one.

With `message`, the rewind atomically queues it as the next turn. `message` has exactly the body of `POST /v1/sessions/{id}/messages` — the same `input` and the same `files` — and is stored the same way, so a turn queued by a rewind carries `tasks.files` like a turn queued by a message and the pod receives those files through the ordinary input path (§11c.2). The client sends the edited input, or the dropped turn's original input when it wants a regenerate. The new turn takes the next `sessions.next_turn` value, never a number a superseded turn held, and its `parent_turn` is `toTurn` (null when `toTurn` is 0). Without `message` the call only deletes: the chain ends at `toTurn` and nothing is queued. The answer is the session view; when a message was queued it also carries the queued turn's task, as `POST /v1/sessions/{id}/messages` returns it.

A rewind is refused with `409 conflict` while any turn is `running` or `queued` — the caller interrupts first (§11a.3) — and with `409 conflict` on a closed session. It is authorized as `session::rewind`, granted to the session's owner by the same baseline policy that grants `session::use`, and writes an audit record of that action.

A rewind does not need a pod. On a `cold` session it cuts the journal manifest (`restore: both`) or leaves it (`restore: conversation`), marks the dropped turns superseded and appends the event, all from the journal and the rows; no pod is started. When the body carries `message`, that turn is queued and cold-resumes the session exactly as any other message to a cold session does (§11a.2). On a `hot` session the rewind replaces the pod: the engine stops the live pod first and, on no lock of its own, waits — bounded by the same `session_pod_wait` the file routes use (§11a.5) — until the backend confirms it gone, because a dying pod's sidecar still syncs the journal and its writes would overwrite the cut; a pod that does not go away within the bound refuses the rewind with `503 unavailable`, nothing cut or superseded. The stopped pod's handle stays on the row, so the supervisor follows the vanished-pod path a lost pod takes (§8.5) instead of a failed supervision: the turn the rewind queues relaunches the pod from the journal the way a cold resume does, so the harness comes back with the shortened transcript, and an idle session goes cold for the next message to resume. `restore: both` installs the manifest filtered at `toTurn` (§8.7's fork filter) as the session's current manifest, and later turns append new generation objects after it; `restore: conversation` keeps the current manifest and the restarted pod restores it unchanged. Superseded objects stay in the bucket, immutable, so a fork at a superseded turn still resolves. Restoring the workspace inside the running pod, without the restart, is a later optimisation. Turn tags written after the change use the stored turn number, not a position in the queue.

A journal with no turn tags cannot be cut at a turn: a `both` rewind below the latest stored turn is `409 conflict` with the same detail a fork gives (`the session's journal has no turn boundaries; this agent cannot be forked at a turn`). `conversation` does not read the journal and never hits that refusal. A cold session with no journal yet has nothing to cut: `both` rewinds it with an empty manifest.

#### Branch

Branching is forking (§8.7). `POST /v1/sessions/{id}:fork` gains an optional `message` with exactly the body of a session message, `input` and `files` included, queued atomically as the fork's first turn — so an edit or a regenerate starts a new branch while the original session stays intact. The fork's own prefix receives the new turn, and `files` on that message are delivered to the fork's first turn the same way a session's first message delivers them (§11c.2): the fork being a different session does not change how its turn's `tasks.files` are staged. The fork's other rules are unchanged — `session::read` on the parent, `session::create` on its operation, idempotent under the caller's key, `atTurn` defaulting to the parent's last active turn. A fork of a cold parent keeps working from the journal alone, pod or not.

A fork at a superseded turn is allowed. `atTurn` addresses a stored turn number, not a position among active turns, and a superseded turn is a valid point: it is how a client switches back to an old version without losing the current chain. The fork's history is that turn's chain — the active lineage up to and including it — and its manifest is filtered at that turn.

The `:fork` response is the new session's view and carries `forkedFrom` and `forkedAtTurn`. `GET /v1/sessions` accepts `forkedFrom=<session id>` and returns only the sessions forked from it, ordered by creation time ascending with the session id as a tie-break, so a client can list the versions of one conversation in a stable order. A session view carries `forkedFrom` and `forkedAtTurn` for any session (both null when it was not forked).

### 11a.8 Agents as tools

Tasks and sessions discover delegated agents through tools, not prompt prose. At each grants mint the broker resolves the caller's pinned revision's `calls` (`<agent>.<operation>`) against each target's current `stable` endpoint, including its canary routing. It writes a `calls` list into the grants file: `{call, org, project, agent, operation, description, inputSchema, deadline}`. `org` and `project` identify the target agent's scope, so task creation does not require reading the parent task or session. `description` is the target Agent's `spec.description` (empty when absent); `inputSchema` is the endpoint revision's compiled operation schema, including the harness default `{prompt, files?}`. `deadline` is the operation's duration, or the server's default task deadline when none is declared. Missing targets, endpoints, revisions or operations are skipped and logged without failing the mint. Older grants files without `calls` read as an empty list.

When the list is nonempty, the engine adds `agents` to `DAIMYO_MCP_SERVERS`. Its built-in MCP server exposes one tool per resolved call, named `<agent>_<operation>` with hyphens replaced by underscores (for example `trip_planner_ask`). The description is the callee's description plus: "Runs the <agent> agent's <operation> operation as a child task and returns its answer; may take up to <deadline>." The tool uses the resolved input schema.

A tool call creates a child task through the loopback API (`127.0.0.1:15003`) with the workload's task token. On MCP initialization the server issues a random `Mcp-Session-Id`. The child's idempotency key derives from the workload id, MCP client session id and JSON-RPC request id, so retries in the same client session reuse the child without colliding with another client's request ids. The server follows `GET /v1/tasks/{id}/events` until terminal: success returns `result.text` when present, otherwise the result JSON; other terminal states return an error result naming the state, reason and message. There is no additional timeout beyond the parent's deadline. Disconnecting the client cancels the child; parent cancellation already cascades (§7.3). Cedar `baseline-task-calls` remains the authorization boundary: discovery grants no new permission, and undeclared calls are never exposed.

The baseline permits a workload token (task or session) to cancel a child task only when the child's `owner` equals the workload principal's `sub`. The org boundary and any org forbid still apply. This permits disconnect cancellation without granting reads of the parent workload or cancellation of unrelated tasks; child event reads still require the org's task-read policy.

Every child task records `parent_task_id`, exposed as `parentTaskId` in task views. Admission infers it exclusively from authenticated workload identity: a task token names its own task; a session token names the session's running, non-superseded turn, locked through child insertion. Queued, finished and superseded turns cannot become the parent. The create body cannot choose the parent. Non-workload callers create root tasks. This delegation link is distinct from a session's `parentTurn` history link.

Admission walks the recorded task-parent chain before creating an agent-initiated child. A parent chain of three delegation levels already occupies the maximum depth (root, child, grandchild); another child is refused with `403 policy-denied`, naming each agent and task in the chain. Repeated task ids are also refused, so corrupt cyclic ancestry cannot loop. This applies to generic REST/MCP task creation as well as the agents tool. Under the parent row lock, admission also counts persisted agent calls and refuses the fifth concurrent or seventeenth total call with `Too many agent calls in this turn`; `[agentCalls]` configures both engine and sidecar limits. Idempotent retries return an already-created child without consuming another call.

`GET /v1/tasks?parent=<task id>` filters to immediate children while retaining all existing org, scope, policy, session visibility and pagination checks. The filter grants no additional read permission. `GET /v1/workload/parent` returns only the authenticated workload's active `{task, childCalls: {total, concurrent}}`, without requiring permission to read the parent transcript. Persisted counts cover immediate agent-initiated children, with `concurrent` counting nonterminal states, allowing sidecar per-turn budgets to survive a restart. A session with no running turn is refused; the sidecar must not substitute its session id for a turn id. Child idempotency keys include this resolved task id so separate turns cannot collide.

Outcome graders and follow-up attempts are trusted engine-generated children, recorded with `agent_call = false`. They retain parent links for visibility and cancellation, but do not consume agent-call counts or add delegation depth. Only a crate-internal outcome admission entry point can select this exemption; no request body or tool argument can opt out. Input validation, Cedar authorization (including external-model forbids), quotas and budgets still apply.

**Background calls** (`docs/specs/2026-10-30-background-agent-calls-design.md`). When the pinned revision of a session enables `sessions.backgroundJobs` and has calls, the broker sets `backgroundCalls: true` in its grants file. Each agent tool whose input schema is an object without its own `background` property then offers `background: true`. Such a call creates the child with `background: true` and `parentToolCallId` in the create body, returns at once with the wrapped start text and `_meta.job`, and is never followed or cancelled on disconnect.

Admission accepts `background` only from a session token whose revision enabled background jobs (else `invalid-input`). Under the session lock, admission marks the child `background_call` and registers an engine-owned job:
- kind `agent_call`;
- generation `engine`;
- `nativeId` = `childTask` = the child task;
- attributed to the running turn.

A background child is exempt from its turn's cancel cascade. The concurrent agent-call count of a turn includes the session's live background calls. The child's terminal transition settles the job in the same transaction, with `result` = the shared `agent_result` wrapper, and inserts one completion: pending, or suppressed when the session is closed. That completion reaches the parent through §11a.9 delivery, warming a cold parent (`WARMED_BY_JOB`).

Session close and expiry move live agent calls to `stopping` and, after commit, cancel each child. `:stop` does the same for one. A runtime cannot report an `agent_call` lifecycle event; it only receipts the delivery.

### 11a.9 Background jobs (approved 2026-10-26)

**Status: deployed 2026-10-31 (server/sidecar c151904; claude-code harness 1c24a22, then c2fb823; omp harness c2fb823, omp 18.14.1 with the job patch, since helm revision 101; opt-in per agent with `sessions.backgroundJobs`).** This section supersedes turn-owned child lifetime and per-turn shared-key accounting for revisions enabling `sessions.backgroundJobs`. Other sessions retain their existing semantics. Native execution stays inside the existing session runtime (CLI pod or Molecule run), not a new A2A task, thread, workflow, or sandbox runner. Local evidence and remaining rollout limits are recorded in `docs/plans/session-background-jobs.md`.

#### Product contract and alternatives

A **background job** is work launched by an admitted turn that may continue after that turn's reply finishes. It belongs to the session and retains its spawning turn/tool call for attribution. A subagent has its own model context; a command has a process/output stream. Both can be inspected and stopped independently. A new human message runs while jobs remain active, without waiting for them or interrupting them.

Choose session-owned jobs rather than either alternative:

- Keeping the spawning turn open reuses today's transport, but queues every human message behind unfinished work; it does not satisfy the product contract.
- Moving every command/subagent into a separate Daimyo task adds admission, pods and delegation semantics to native execution, changing its workspace and context model.
- Session-owned jobs reuse native execution with observation, control and admitted follow-up. This is the implemented approach.

Foreground work is unchanged. An explicit native wait keeps the reply active; ordinary messages still queue and Interrupt & send aborts only that reply/wait. Merely having background jobs does not keep the reply active. Session close, expiry, and a forced process replacement end the jobs; ordinary reply completion does not.

#### Job identity, state and events

Persist a session job projection and an append-only `daimyo.session.job.v1` event. A job carries `id`, monotone `revision`, `session`, `generation`, `nativeId`, `kind` (`subagent`, `command`, or the engine-owned `agent_call` of §11a.8), `originTask`, `originTurn`, `parentToolCallId`, optional `parentJobId`, optional `childTask` (agent calls only), `label`, `state`, creation/start/end timestamps, optional `exitCode`/failure, and bounded result/output references. Command metadata includes the command and cwd subject to the existing redaction policy. Native IDs are namespaced by runtime generation; a restarted CLI cannot accidentally update or stop a previous process's job. Runtime adapters map their own names onto these kinds: omp's native `agent` and Claude's `local_agent` are `subagent`.

The accepted wire extension `outputSnapshot?: {baseCursor: number, text: string, eof: boolean}` retains at most 65,536 UTF-8 bytes with absolute byte offsets. Reports persist this tail atomically with the job, allowing bounded output reads after runtime loss with an explicit retention gap. `JobReport` remains `{generation, eventId, job, consumedBy?}`; delivery state is internal. Service readiness belongs to the native launching-call result, not a public `ready` field or a terminal completion.

States are `running`, `stopping`, `succeeded`, `failed`, `canceled`, and `lost`. A stop request records `stopping`; only native acknowledgement establishes cancellation. Completion racing a stop preserves the observed terminal outcome. `lost` means the runtime disappeared without a terminal result, not an assumed successful stop. Terminal state is monotone; a final transcript/result fetched after terminal state may enrich output without reopening execution.

Lifecycle snapshots are durable session events, including updates received while no turn is active. They use the existing session-wide sequence, outbox, wake, SSE replay, org isolation and archive path. Child progress still updates the step beneath its spawning call, even after that reply ends; it never becomes parent text or attaches to whichever human turn happens to be running. Do not duplicate job snapshots into unrelated turn logs. Reconnect folds snapshots by stable job identity and revision; it does not infer job death from a terminal turn.

Raw command output is not one durable CloudEvent per write. Spool it under the session workspace, expose byte-cursor reads bounded to 64 KiB per response, and publish only bounded/coalesced progress snapshots with the latest cursor. A response reports `nextCursor`, `eof`, and any retention gap explicitly. Preserve stdout/stderr identity when the runtime provides it; PTY output is an explicitly merged stream. Apply existing inline-result/event limits and artifact retention; output too large for an event stays a referenced artifact. Closing archives retained output before normal pod cleanup; abrupt pod loss guarantees only already-journaled/uploaded bytes, and exposes missing output rather than fabricating it.

#### Runtime seam and transport

The harness owns one session-lifetime job module behind a small interface: observe snapshots, read output, stop a job, and accept pending completions under an admitted execution context. The same module has native omp and Claude adapters; it does not launch a second shell scheduler or reimplement their subagent loops. `SessionProcess` must route job frames to this module even when it has no active turn instead of discarding stdout between turns. Standalone tasks remain turn-owned: drain or stop their jobs before final task completion, then close the process.

The pod reports snapshots/completions through the existing sidecar API proxy to `POST /v1/sessions/{id}/job-events`. Only that session's workload token may report, with its current runtime generation; a body cannot select another session or principal. The engine derives origin from an admitted execution context or a registered parent job's context, including nested launches after the original reply ended; a later active human turn is not a substitute. Job registration is acknowledged durably before the spawning reply can finish. Deduplicate reports by `(session, runtimeGeneration, native event id/sequence)`. A stale generation is refused. Keep unacknowledged reports in a bounded, journaled spool; backpressure launches and pause native producers at safe boundaries when it fills, rather than silently drop lifecycle/completion records. Logs are output artifacts, not report-spool entries.

The engine remains the sole turn scheduler. Its leased session supervisor forwards job controls to the live harness over authenticated internal pod control, using generation-fenced request IDs and acknowledgements. Reuse the A2A connection/launcher reachability and existing sidecar trust model, but do not encode control as a human prompt or ask a model to issue a kill command. Adoption reconciles the native job inventory and unacknowledged report/control IDs before admitting the next turn. A control transport failure leaves a stop visibly pending; it is not an acknowledgement that the process died.

#### Completion delivery and follow-up admission

The invariant is **admit before execute**: native completion cannot start parent model/tool work before Daimyo has admitted and dispatched its execution context. Merely noticing `agent_start` and assigning a turn afterward violates authorization, quota, budget and journal ordering.

Each completion has durable delivery state `pending`, `claimed` (with target task), or `delivered`, separate from the job's terminal state. Commit its event and pending delivery atomically. When a native wait consumes a result inside an active turn, acknowledge that same completion so it cannot also create a follow-up. A stop/failure is a completion too; session close suppresses follow-ups.

Under the session row lock, the supervisor selects work in this order: an acknowledged in-flight turn, already-queued human turns in their existing order, then pending completions. At dispatch, attach available completions to the selected human turn when possible. If no human turn is queued, coalesce the currently pending completions into one ordinary task/turn with `trigger: {kind: "job", by: <session workload subject>}` and explicit `jobIds`. It has no human message bubble. An already-running human turn may accept completions only at a runtime-supported safe step boundary; otherwise they remain pending. Never interrupt an active turn to deliver a result.

The engine-generated turn uses the pinned session operation, owner authorization and existing admission limits; the workload reporter cannot choose arbitrary input, operation or grants. Its payload is a tagged completion envelope separate from the operation's user-input schema, not an invented human prompt. Re-check the owner's current permission to use/invoke the session. The task/view and session history carry its origin and job IDs, including cold resume, fork and rewind. Deliver only persisted results from that session/generation; use one idempotency key for the claimed completion batch. A racing human message queues after a follow-up already dispatched, or takes precedence if it was queued before selection; it cannot preempt work that has started.

Claiming a completion does not consume it. Send the stable delivery ID to the native adapter, record acknowledgement when it enters model context, and retain that receipt in the native journal so redelivery/adoption cannot inject it twice. Admission refusal leaves results visible and undelivered with the refusal reason; budget/policy refusal does not spin repeated wake attempts. Quota deferral uses existing work discovery/backoff. No model call is made until the refusal is cleared or a permitted turn receives the result. Once a delivery and its output are durably retained, a policy/budget-blocked delivery alone does not pin the pod; a later permitted turn restores it from storage. Results are not evicted merely because a native manager's short retention window expired.

omp's `agent_end` with `awaitingAsyncWork: true` closes the current reply only after registration/report flush, while preserving its native jobs. It is not equivalent to every nonterminal `agent_end`: retry/follow-up scheduling inside an admitted reply keeps that reply open. An explicit `wait` remains part of the active reply until it returns or is interrupted.

#### Commands, services and cancellation

Support both explicit background commands and native foreground-to-background promotion. A finite command reports its exit status/output once, then becomes a pending completion. A named long-running command/service uses `kind: command` plus `mode: service`; readiness is distinct from exit. Successful startup returns readiness to its launching call, not a fake job completion. It stays visible and pins the session until stopped or exited; log writes and readiness do not repeatedly wake the parent. A terminal exit is delivered once like any other command result. PTY/interactive commands retain native input and merged-output semantics; unsupported promotion is refused explicitly rather than silently changing execution mode.

Stop/Interrupt & send acts on the current parent reply or wait, not already-backgrounded jobs. Foreground tools are interrupted as today. A job row's Stop acts only on that job and its owned descendants/process group; it cannot select a sibling by a reused native ID. Session close/expiry stops all jobs, suppresses pending wakes, and applies existing bounded teardown/escalation. If interrupting a wedged CLI requires killing it, its jobs become `lost`/`canceled` according to evidence, and the interruption is surfaced; no adapter may promise preservation across actual runtime death.

Jobs inherit the launching execution context for tool policy, approvals, audit, model grants and workspace access, including nested jobs. Session permission endpoints must resolve that origin context rather than require a currently running parent turn or borrow a later human turn. Local group denial still applies without an approval endpoint. Background command inspection/stop must not require granting arbitrary filesystem writes to the model; the harness's authenticated job-control path owns those operations. A background job cannot bypass a denied Bash group by selecting native eval/exec or an internal URL. The MCP sidecar rejects malformed or repeated background-identity headers before contacting the upstream; it never reinterprets an invalid identity as a foreground call, and removes the internal header before forwarding. A permission request is foreground only when `backgroundJob` is absent; null, partial, or whitespace/control-containing identities are invalid input, not a fallback to the current turn. Approval registration and origin lookup take the session-state lock before reading the job, so close/expiry and approval insertion serialize; a closed session cannot park a new call against an otherwise-running task row.

#### Session lifetime, history and accounting

Any `running`/`stopping` native job or runnable pending/claimed delivery makes a session busy for idle cooling and LRU selection, even when its parent is idle. A live `agent_call` job does not: its child runs in its own pod, and its completion warms the session when it arrives (§11a.8). Do not fake this by continually touching `last_activity_at`; check busy state under the same lock used by cooling/eviction. Re-check job registration and delivery state before committing cold. A durably retained policy/budget-blocked delivery is the exception described above. The idle window starts after the last runnable job/delivery and turn settle. Session `maxLifetime` remains a hard cap; jobs cannot extend grants or the session beyond it.

An upgrade that needs process replacement waits for nonterminal jobs and claimed deliveries before retiring their pod; durably retained unclaimed completions transfer to the replacement without executing twice. A changed launch-time output schema/permission hook must not silently rotate a busy CLI; refuse the incompatible turn with an explicit conflict until jobs settle, while unchanged compatible turns continue. Rewind is refused while jobs are nonterminal or deliveries are claimed. Once those settle, rewind atomically suppresses any unclaimed completion whose origin it supersedes, retaining the result for audit; that completion must not wake the shortened conversation. Fork copies conversation/workspace state, never live processes or pending completion obligations; the original session keeps its jobs. A confirmed pod loss terminalizes its nonterminal jobs as `lost`; ordinary workspace/journal restore does not restart arbitrary shell commands or pretend live child contexts survived. Durable parent-turn replay retains its existing replay-safety guard.

Concurrent native subagents invalidate §8.4's assumption that session-key spend growth belongs to the next turn that ends. For background-capable sessions, the session is the authoritative ledger scope and receives all shared-key spend, including periods with no active parent turn. Org/project billing and admission count that spend exactly once, not both as session and turn spend. Retain task-scoped accounting for standalone tasks. Turn/job usage may be attributed only from reliable runtime/request identity; shared-key differences are never presented as exact per-turn cost. Native usage totals remain estimates and do not replace the provider's authoritative session bill. The cutover must migrate read/aggregation paths, not create a second bill.

Agent `spec.sessions` gains `backgroundJobs` (boolean, default false) and `budgetUsd` (a required positive session-wide cap when `backgroundJobs` is true), frozen into the pinned revision. Do not reinterpret an existing per-turn grant as unlimited background spend. The broker caps all session model grants/renewals by the remaining session allowance and org/project budget, including overlapping old/new key windows. Parent follow-ups pass normal admission and harness turn limits; child execution retains native limits within the same session budget. Budget exhaustion stops model-consuming work and refuses new follow-ups. Command deadlines, pod CPU/memory and maxLifetime still apply independently of model spend. Cooling/revocation settles outstanding session spend even without an active turn. The accounting mode is immutable for the life of a session and its shared-user budget may only grow: an upgrade may neither change background-job enablement nor lower its effective budget. Such a change returns a conflict and requires a new session. An unchanged or larger cap permits ordinary revision upgrades once jobs and claims settle; after a larger one, the first key minted on the new revision raises the shared user's cap to it and keeps its spend, while a user whose cap is above the minting revision's, or that has a reset window or team, still fails closed. A closed session that never issued a model grant settles at zero without a provider read; missing usage for an issued credential is not treated as zero.

An admitted turn of a session with background jobs starts only once the session's spend has been read below `budgetUsd`. A reading that fails (the model gateway restarting, say) is not a spent budget: the supervisor retries the turn on its usual backoff for five minutes after the turn was admitted, and only then fails it, with reason `start` and the message "the session spend could not be read for 5 minutes, so the turn did not start", never as `budget`.

#### External surfaces and cutover requirements

- `GET /v1/sessions/{id}/jobs` lists job snapshots; `GET /v1/sessions/{id}/jobs/{job}` returns one. Both require `session::read`.
- `GET /v1/sessions/{id}/jobs/{job}/output?cursor=&limit=` reads retained bounded output under `session::read`, never an arbitrary supplied workspace path.
- `POST /v1/sessions/{id}/jobs/{job}:stop` requires `session::use`, is idempotent by control ID, and returns `202` while acknowledgement is pending or `200` for an already-terminal job. It does not create a turn.
- The session view adds job counts independently of foreground turn state. Existing session SSE carries job snapshots between turns and queued/running job-origin turns with `jobIds`; existing archive/export/history readers retain both. Live output remains cursor-based, not replayable SSE deltas pretending to be a complete log.
- The session view advertises `backgroundJobs: {supported, kinds}` from the admitted revision and runtime handshake. `supported: true` requires observation, output reads, independent stop, deferred completion delivery and foreground-only interrupt for every advertised kind. Enabling background jobs on a runtime lacking that contract is refused at revision validation; unknown support is not success. This is capability reporting, not a fallback that silently runs turn-owned jobs under the new UI.

Implement this as one coordinated cutover of §6.3 child lifetime/protocol rules, §6.5 session job/delivery storage, §8.4 ledger ownership, §9.4 origin-aware permission context, §11a.2 cooling/eviction/upgrade, §11a.3 turn selection, §11a.4 history/context, §11a.5 budgets, §11a.7 rewind/fork, §12.1 events, §14.1 trigger/OpenAPI/routes and §15.1 archives. Existing sessions with an older pinned runtime keep their existing behavior until explicitly upgraded; a newer client must not infer background capability just from `harness.kind`.

#### Pinned-runtime evidence and required adapter work

The upstream source findings motivated the pinned integrations; they do not describe the patched runtime on their own:

- omp 18.14.1 [`tools/bash.ts`](https://unpkg.com/@oh-my-pi/pi-coding-agent@18.14.1/src/tools/bash.ts) exposes `async`, automatic promotion and named services. [`async/job-manager.ts`](https://unpkg.com/@oh-my-pi/pi-coding-agent@18.14.1/src/async/job-manager.ts) shares managed jobs across `bash`, `task` and `eval`; named services use a separate native manager. Both native inventories need observation/control, but adding eval as an exposed Daimyo tool is outside this change.
- omp's pinned [`RPC commands`](https://unpkg.com/@oh-my-pi/pi-coding-agent@18.14.1/src/modes/rpc/wire/commands.ts) expose subagent subscription/list/transcript/stop/steer, not generic command-job inventory/output/stop or a completion-delivery admission gate. Native [`async-result` delivery](https://unpkg.com/@oh-my-pi/pi-coding-agent@18.14.1/src/session/async-job-delivery.ts) can resume the parent automatically. Full support therefore requires an explicit pinned runtime integration exposing the job module and deferred delivery; buffering stdout after auto-wake is not sufficient. An asynchronous extension hook is not, by itself, proof that all synthetic runs and queue races are gated.
- The pinned [Claude Agent SDK 0.2.123 tarball](https://registry.npmjs.org/@anthropic-ai/claude-agent-sdk/-/claude-agent-sdk-0.2.123.tgz), `sdk.d.ts`, declares `task_started`, `task_progress`, `task_updated`, `task_notification`, `task-notification` origin and `stopTask(taskId)`. It does not declare the newer `background_tasks_changed` frame. Its `sdk-tools.d.ts` includes background Bash/Agent inputs and TaskOutput/TaskStop. Typings do not prove idle auto-wake or foreground-only interrupt behavior. The pinned Claude adapter must establish those semantics before claiming parity; silently dropping notifications or assuming a later CLI's behavior is unacceptable.
- The SDK now routes idle lifecycle frames to its session registry and flushes registration before reply completion. Enabled omp sessions distinguish awaiting-background replies from internal retries and preserve jobs on foreground abort. Claude uses a checksum-pinned extraction/patch of its own 2.1.123 native source: durable hook registration precedes child queries and Bash execution, the native scheduler defers completion injection, and root runs clear child async-local identity. A model-proxy gate rejects refused child registration, including model overrides. Native hooks use the resolved permission endpoint when available; otherwise declared local allow/deny policy applies. Live and terminal Claude output retain a UTF-8-aligned 64 KiB tail with absolute byte offsets and explicit gaps, including after an earlier live read.
- Claude named services use native background Bash with `name`, `ready: {log}` and `run_in_background: true`. Readiness waits for a literal native-output substring for at most 30 seconds; timeout is reported as not ready and leaves the job inspectable/stoppable. Duplicate live names are refused. Automatic foreground-to-background promotion is disabled for enabled Claude sessions because it has no durable pre-execution registration seam; explicit background work remains available.
- Molecule retains native jobs outside the per-reply Wasmtime store. Orion consumes durable jobs independently of foreground turn settlement. Runtime evidence uses real execution with deterministic local model/report endpoints; it is not production-provider, container-image or deployment proof.

#### Acceptance evidence required before rollout

Use the pinned real CLIs against deterministic local model endpoints, plus actual engine/sidecar/session transport and Chromium for Orion. Prove a subagent and a finite background command survive the first reply, a second human turn completes before either job ends, and each eventual result reaches the parent exactly once. Observe streamed command output while idle, including explicit cursor gaps and final nonzero exit status. Prove a named service remains running after readiness and stops independently.

Exercise interrupt-during-wait with jobs preserved, stopping one of two jobs, completion/stop races, queued human/completion races, admitted-before-model wake-up, budget/policy refusal, session idle eviction pressure, session expiry/close, CLI/pod loss, supervisor adoption and duplicate report/delivery replay. Verify origin-aware denied/ask tools inside a background child when no parent reply is running, and verify aggregate billing counts overlapping parent/child spend once. Fork must not clone jobs or wake obligations; rewind/upgrade/rotation must obey the explicit busy rules. Source inspection, fake CLI frames and unit tests alone cannot establish these lifecycle guarantees.

## 11b. No machines

Daimyo has no machines: no machine API, no machine classes, no SSH or port tunnelling, no sharing or fork of persistent computers. Persistent dev environments, desktops, browsers, and computer use are external systems reached as MCP servers, granted per agent with `mcp` grants (§9.1) — for example Coder for dev workspaces, or Deskplane for desktop and browser sessions with watch and takeover URLs. Daimyo has no API specific to any of them. Their tools get the same per-tool allowlists and tool permission policies (§9.4) as any MCP server; where the allowlist must be a hard boundary, use the server's own auth to enforce it as well (§9.1). On aether, `<org>-tasks` egress is opened to each MCP server an org grants.

## 11c. Files and memory (M7)

### 11c.1 Org storage layout

Each org bucket (`daimyo-<org>`) has fixed prefixes; Daimyo never proxies file bytes through its API (presigned URLs and the `s3` grant instead):

| Prefix | Contents | Lifetime |
|---|---|---|
| `agents/<agent>/home/` | The agent's persistent home, shared by all its tasks and sessions | until deleted |
| `memory/<store>/` | Memory stores (§11c.3) | until deleted |
| `sessions/<id>/` | Session workspaces (§11a) and scratch | session + retention |
| `tasks/<id>/` | Task archive and artifacts (§15.1) | §17 retention |
| `projects/<project>/` | Project-shared files | until deleted |
| `users/<sub>/` | A person's files, e.g. phone uploads | until deleted or `expiresAt` |
| `datasets/` | Evaluation datasets (§15.3) | until deleted |

### 11c.2 Files

`POST /v1/orgs/{org}/files` returns a presigned PUT for a key under a prefix the caller may write, with optional metadata `{project, expiresAt, contentType}` recorded in `files`, and a required `sizeBytes`: the URL signs `Content-Length`, so it accepts exactly that many bytes. The caller uploads the bytes to that URL, and `POST …/files/{key}:complete` records the size the bucket holds: a completion for an object that has not arrived is `409 conflict`, and a claimed size that differs from it is `422`. `GET /v1/orgs/{org}/files?prefix=` lists the caller's visible files, and an empty prefix lists every file the caller may read; `GET …/files/{key}` returns a presigned GET; `DELETE` removes the object and the row. Keys are single objects, never directories.

**Keys and prefixes.** A key is a normalized object key: no leading `/`, no empty, `.` or `..` segment, no `%`, `\`, `?`, `#` or whitespace, at most 1024 bytes, and it must begin with one of the §11c.1 prefixes (`agents/<agent>/home/`, `memory/<store>/`, `sessions/<id>/`, `tasks/<id>/`, `projects/<project>/`, `users/<sub>/`, `datasets/`). Percent-decoding is applied once before the check and must not change the key, so `%2e%2e`, `%2f` and double-encoding cannot escape a prefix. The files API writes only `users/<sub>/…` and `projects/<project>/…`; every other prefix (`agents/`, `tasks/`, `sessions/`, `memory/`, `datasets/`) is refused as invalid before any decision, and a `projects/` key must name a project that exists in the org, with any declared `project` equal to it. A `users/<sub>/` key under another person's name is `policy-denied`. The default key, when the body omits one, is `users/<sub>/<ulid>` for the caller. Decision (campaign 2 H2-02): `<sub>` is the principal's person name, its id without the `user:` prefix (`user:ada` → `ada`; a service's id as it is). It is not the IdP's `sub` claim, which Daimyo does not carry. The `<owner>` placeholder of §9.1 expands to the same name.

**Authorization.** Cedar actions `file::read`, `file::write`, `file::delete` on a `File` resource whose attributes are `prefix`, `prefixes` (every directory prefix of the key — Cedar has no string-prefix match, so policies test set membership), `owner` (the `<sub>` a `users/<sub>/` key names, read from the key and never from the row; empty for any other key) and `project` (the `<project>` a `projects/<project>/` key names). Baseline: a user or service may read, write and delete objects under its own `users/<person>/` prefix, and objects under `projects/<project>/` for a project it can `agent::read`; a task may read any object its caller could read and may write only under `agents/<its agent>/home/` and `tasks/<its id>/`. Anything else needs an org `Policy`. A task's caller is the outermost link of its token's act chain: the task acts for whoever started it (§7.3), so the creator heads the chain the broker mints into the token, and the Task principal entity carries it as `caller` beside `agent_home` and `task_prefix`, and as `caller_person`, the caller's person name.

**Expiry.** `expiresAt` is at most 30 days out. A sweeper under `LockKey::Sweeps` deletes expired rows and their objects every 5 minutes; the org bucket also carries an S3 lifecycle rule per prefix.

**Inputs.** Tasks and sessions accept `files: [{key | prefix, path}]` (at most 32 entries, 1 GiB total). Each `path` is relative, rejects `..`, and lands at `/workspace/inputs/<path>`; a `prefix` names a directory (one trailing `/` is implied), is authorized as that directory, and copies every object under it, preserving the remainder of the key. For a task or a session's first turn, the files are fetched before the agent starts by the `fetch_inputs` init container. For later turns on a hot session, the same pod receives the files before the turn through the sidecar's internal HTTP endpoint, where each file is staged and atomically replaces its destination. The sidecar retains its read-only `/workspace` view for snapshots and journals and mounts the same whole workspace read/write at `/live-workspace`; the endpoint fixes its destination to `/live-workspace/inputs`, while the agent still sees `/workspace/inputs`. Kata requires this disjoint whole-volume alias: a writable mount nested beneath a read-only mount cannot start, and a workspace `subPath` does not share the agent's guest filesystem. The same alias is where the sidecar reads and writes the workspace files a tool call names (§9.6). An unsupported endpoint (as with an older sidecar) falls back to restarting the pod and fetching through the init-container path. For live delivery, each presign/download failure gets at most three attempts with backoff, re-presigning for every attempt; if they are exhausted, the turn fails with a clear message naming the file and the pod is retained. A key or prefix the caller may not read, or a key that does not exist, fails admission with `policy-denied` or `not-found` and starts no pod.

**Fetch lists.** The `fetch_inputs` and `fetch_memory` init containers are handed a JSON list of presigned GETs, one per object. Up to 96 KiB the list is the `--list` argument of `daimyo-sidecar inputs`. A longer one is stored zstd-compressed in the task's grants Secret (`inputs.json.zst`, `memory.json.zst`), projected read-only at `/fetch` into the init container that needs it and no other container, and named with `--list-file`. Linux does not start a program with one argument over 128 KiB, so before 2026-11-23 a file input with a few hundred objects (about 250 presigned URLs), or a memory namespace with that many documents, gave a pod that failed at once with nothing in its log. A short list stays an argument so that a session whose pod is relaunched on an older sidecar image, which does not read `--list-file`, still starts. The lists of live delivery to a hot pod (`inputs --live --list`) are still arguments.

**Quotas (§17).** One object is at most 1 GiB; an org holds at most 100 GiB and 100,000 files. A presigned upload that would exceed either is `quota-exceeded` (429).

**MCP and CLI.** `files_upload` stores an inline body up to 10 MiB and otherwise returns the presigned URL; `files_list` and `files_get` mirror the routes. `task_create` and `session_send` accept `files`. `daimyoctl files ls|put|get|rm`.

**Audit and archive.** Every upload, completion and delete appends an audit row. A task's `files` inputs are named in its archive `task.json` (§15.1).

**`s3` grant (§9.1).** `s3: {prefixes: [{prefix, access: read | write}]}`. A prefix is one of the §11c.1 prefixes except `memory/` — the memory stores are never granted to an agent (§11c.3) — and may use the placeholders `<self>` (this task's own `agents/<agent>/`, `tasks/<id>/` and, for a session turn, `sessions/<id>/`; each expansion keeps its trailing slash, so a prefix is written `<self>home/`, not `agents/<self>/home/`, which expands to `agents/agents/<agent>//home/` and is refused) and `<owner>` (the creating caller's `users/<sub>`). The broker resolves the placeholders at mint time, so the sidecar only ever sees concrete prefixes. The sidecar serves an S3-compatible endpoint on `127.0.0.1:15007`; the agent gets `AWS_ENDPOINT_URL=http://127.0.0.1:15007`, `AWS_REGION`, and dummy `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` that the sidecar never forwards. It parses path-style and virtual-hosted requests, checks the bucket is the org bucket and the key is inside a granted prefix with a sufficient access, or under a `memory/` mount of the grants file's `memory` section on a request carrying the sync's internal credential, re-signs with SigV4, and streams the body. Bodies stream in both directions: the signature carries the SigV4 `UNSIGNED-PAYLOAD` constant rather than a digest, and a request whose `Content-Length` exceeds the §17 object cap is refused before its body is read. Anything else — another bucket, a `..` segment, a percent-encoded slash or dot, a prefix the grant does not name — is a 403 S3 `AccessDenied` and is never forwarded.

**`s3` grant details (§11c.2, decided at implementation).** Virtual-hosted addressing names the bucket by the `Host` header's leftmost label (`<bucket>.<host>`) and takes the whole path as the key; an IP address, `localhost` or a single-label host is path-style, so `Host: s3.local` with a path-style request reads as bucket `s3`. A copy (`x-amz-copy-source`) is authorized on its source as a read of this bucket: the source must sit under a prefix the grant names with `read` or `write` access, or the request is 403. A versioned source (`?versionId=`) and a second copy-source header are refused. The proxy forwards and re-signs the headers that change what the bucket stores or does: `x-amz-copy-source`, `x-amz-copy-source-range`, `x-amz-copy-source-if-*`, `x-amz-metadata-directive`, `x-amz-tagging`, `x-amz-tagging-directive`, the conditional `If-*` headers, `x-amz-meta-*`, and `Content-MD5`, `Content-Type`, `Content-Disposition`, `Content-Encoding`, `Content-Language`, `Cache-Control` and `Expires`. Every other client header is dropped. A session's `<owner>` is the session's owner, the principal that opened it, as a task's is the principal that created the task.

### 11c.3 Memory

A **memory store** is a named, versioned directory of text documents (markdown by convention) that agents read and write with ordinary file tools.

- **Definition.** A store is created through the API (`POST /v1/orgs/{org}/memory-stores` with `name`, `project` and an optional `owner`) and never by being mounted. A store with an `owner` (a person, as their `sub` or bare name) is that person's alone under the baseline policy; one without is shared. A store belongs to one project and mounts only into that project's agents: a mount of a store another project owns is `Ready=False` with reason `MemoryMountInvalid`, the API and the sync refuse a task's access to another project's store, and a `POST` with a `project` that does not exist is `422`.
  A task or a session **holds** the stores its agent's spec lists, `Agent.spec.memory: [{store, access: read | write, instructions}]`, which every workload of the agent gets, plus the stores its caller attached when it created it: `memory: ["<store>" | {store, access, instructions}]` on the session create, task create and session import requests (REST and MCP). An attached store must exist (`404`), belong to the agent's project, and be the caller's to attach: `memory::attach` on the store, plus `memory::write` for a `write` attachment and `memory::read` for a `read` one. With no `access` the caller gets `write` when it may write the store and `read` otherwise. `instructions` (at most 4096 bytes) says how to use the store in that workload and is shown to the agent beside the store's own `description`. A task that no request creates is given its stores by the spec that starts it: a schedule, a trigger and a workflow's `agent` step each take `memory: [{store, access, instructions}]`. That declaration is the grant, checked for existence and project when the task starts and not against policy; a standalone `Schedule` written through the API is checked against its writer when it is written. Attachments are recorded in `memory_attachments` in the create's transaction and are the only record of them; a launch, a cold resume and a molecule run resolve their mounts from what the workload holds.
  Changed 2026-11-28 (SPEC-0004). Before it a mount could say `scope: perUser`, which mapped to `memory/<store>/users/<person>/` with the person derived from the caller, and requests named that person with `user`. Both are removed: a spec that says `perUser` is `Ready=False` (`MemoryMountInvalid`), a revision compiled before the removal mounts nothing for such an entry, and a request that carries `user` is `422`. A person's memory is a store of its own (by convention `<base>-<person>`), which the product creates and attaches. `POST /v1/orgs/{org}/memory-stores:split-users` moved the existing per-user namespaces into such stores, once. Where the paragraphs below still say "namespace", "the person's namespace" or "`perUser`", read the store: a store has one namespace, the empty one. A dream of a store with an owner runs as the owner and a shared one as the upkeep service; a store's conversations are those of the workloads that hold it; recall reads the caller's own conversations with the agents whose workloads hold a store the caller holds. SPEC-0004 §10 lists what of its design is not built.
- **Mount and sync.** Before the agent starts, each attached store is copied into `/memory/<store>/` (read-only stores mounted read-only). Changes are written back at the end of every task or turn, and every 60 s while a session is hot, by the sidecar (diff-only), through its own S3 endpoint under an internal credential the grants file carries and the agent process cannot read: the agent-facing S3 endpoint never grants `memory/`, read or write, so the mounted directory is an agent's only memory write path and every change reaches the store as a version through the engine. A sync request (an upload, a delete or a report) that gets no answer within 60 s is abandoned and the next tick retries the same changes, so one unanswered request never stops the sync. Each copied file keeps the time its version was written as its modification time. Concurrent writers never overwrite one another: each reported change names the version its copy started from (`baseSha256`) and the report lists every document the mount knows (`known`). When the store has moved past a change's base (another session, an API write or an approved dream wrote meanwhile), the engine records a line merge of the two edits instead: lines only one side changed take that side's change, and where both changed the same lines the store's come first and the mount's lines it lacks follow; a deletion of a document written again since is refused and the store's version stays. The answer lists the store's current documents (`current`, each with its write time and, where the mount's copy differs, a presigned GET); the sidecar fetches each newer document over a local copy the agent has not touched since the walk, removes documents deleted elsewhere likewise, and adopts the result as its baseline, so an open session sees other writers' versions within one tick. The engine's end-of-turn `memory-sync` exec asks the running sidecar's syncer through `POST /memory/sync` on the readiness port, so the baseline it reports from is the one the loop moved; a sidecar without that route, or a report without `known`, keeps the old replace-on-sync behaviour. The memory section carries the server-held storage credential (`storage: {endpoint, region, accessKeyId, secretAccessKey}`), and the sidecar serves its S3 endpoint from it when the pod holds no `s3` grant of its own, with no prefix, so only the sync's `memory/` keys pass: an agent that declares memory but no `s3` grant still syncs. A sync that fails for a mount is counted in the result line's `failed` and metered `failed`, never `synced`. The sidecar signs each object key with every path segment URI-encoded, as the bucket computes its signature, so a per-user key with a `:` (a service's `users/ci:marrow/`) uploads. A note is appended to harness agents' system prompts naming each mount and its description; SDK agents read `DAIMYO_MEMORY` (JSON list of mounts).
  Every harness turn (the SDK runner, `memoryBrief`) starts with a `[Your memory: …]` block listing each mounted store's files as they stand at that turn, each with its modification time (`YYYY-MM-DD HH:MM UTC`, the time its version was written), top-level files newest first (at most 40, the rest counted) and each folder as one line with its file count and newest time; an empty store is named as empty. The block is rebuilt on every turn, so the agent sees what other writers recorded since its last turn.
  A store's `MEMORY.md` at the root of the mounted namespace is its index: who the person is, how they want to be worked for, what is going on now with dates, and one line per other document saying what it holds. The dreamer writes it and keeps it within 200 lines and 25 KB, and no fact stands in it alone. The block gives it in full (cut at those sizes, with the number of lines left out) after the file lists, on the first turn a runner process handles for a conversation, on the first turn after the file changed, and again after 30 turns without a change, since a CLI that summarizes a full context may have dropped the earlier copy. It is not repeated on every turn: 25 KB at the head of each turn of a long conversation would fill the context with copies. The block's first line says a line of memory is a claim with a date, to be checked in its file before a costly action and corrected in the same turn when wrong.
  The three newest files of the namespace's journal, `journal/<yyyy-mm-dd>.md` (Upkeep, below), are given in full the same way after the index, oldest first, each cut at 150 lines or 12 KB and each once per version: what the observer noted from conversations since the last dream is the newest thing known and stands in no other document yet.
- **Versions.** Every written document is a new immutable version (`memory_versions` rows: store, path, version, sha256, size, task/session, author principal, created_at; bodies in S3 under a versioned key). A write by a session turn records the session and the turn that wrote it. A document path is taken literally: a percent-encoded path (`%2F`, `%2E`) is refused with `422` on every surface that carries one — the REST routes (URL path and query), the MCP tools and the sync report — never decoded. A normalizing ingress may decode unreserved escapes (`%2E` → `.`) before the API sees the request target; that is the ingress's doing, and what the API receives it takes literally, with a segment that decodes to `.` or `..` refused wherever it arrives. `GET /v1/memory-stores/{id}/memories?path_prefix=&depth=`, `…/memories/{path}` (`?version=`), `PUT` (edit), `DELETE`, `…/versions`, `:restore {version}`; `daimyoctl memory ls|cat|edit|log|restore`; MCP `memory_*`.
- **Listing.** `GET …/memories` carries each document's current `author`, `taskId` and `sessionId`, the attribution its newest version records, as `…/versions` carries them per version. A per-user listing is the caller's own `users/<person>/` directory and nothing else.
- **Search.** Optional per store (`search: true`): an indexer embeds changed documents (chunked, via the LiteLLM embedding alias) into `memory_chunks` (pgvector + PostgreSQL full-text). The sidecar serves `memory_search` as a built-in MCP tool (hybrid full text + vector, top-k with paths and snippets), so large stores don't need to be read whole. A search by a task that names no `user` reads the namespace the task's own mount of the store maps to, its person's for a `perUser` mount (until 2026-11-24 it read the shared namespace, so `memory_search` found nothing for an agent that mounts a store per user, which on aether was every agent of the personal store). The indexer reads documents oldest change first in batches; a deleted document is owed until its chunks are removed and then leaves the queue (until 2026-11-24 it stayed owed for good, and a namespace with a batch's worth of deleted documents stopped every later document of every store from being indexed). Chunks are ranked the way recall ranks them (Recall, below): a text pass that scores a chunk by the rarity of the query's words it holds, a vector pass behind `embeddingQueryPrefix`, fused by reciprocal rank, and with `rerankModel` ordered by the cross-encoder (a rerank that has not answered in 8 seconds is given up, and the fused order stands). A document stands where its best chunk stands, with that chunk's score and snippet, and `matched` says which passes found any chunk of it. Measured 2026-11-24 on one person's 11 documents (84 chunks) with 168 questions written from its chunks: the text pass as first built required every word of the query and matched no chunk for 150 of them; summing a document's chunk ranks, as first built, put the right document first for 61%; placing it by best chunk of the new passes, 77%; reranked, 84% (among the first two, 98% with fifteen chunks from each pass and 99% with thirty), and the snippet shown was the chunk the question came from for 81% against 71%.
  One search of both. The sidecar's `memory_search` tool answers the store's `items` and, beside them as `conversations`, the four best passages of the caller's past conversations for the same query (the recall route, below, asked at the same time; a recall that fails or finds nothing leaves the answer as the store gave it). `recall_search` stays for more passages or a span of dates, and the note appended to a harness agent's system prompt says which is which. Added 2026-11-24, on a measurement of one person's history: of 89 lasting facts the person had stated in conversations (a local model picked them out of 500 turns and a second pass kept the specific ones), the index and the two best documents of a search held 40, the eight best recall passages 77, and the two together 83, so an agent that searched the documents alone, as agents did, missed half of what the person had told it. Of 213 questions about what was said, a passage with the answer was among the first four for 93% and among the first eight for 95%.
- **Dreams.** A built-in `dreamer` harness agent consolidates a store: input = the store plus the archived conversations of its agents' tasks and sessions, handed over as files (filters: time window, `instructions`); output = a new **candidate** version set (merged duplicates, stale entries replaced, new insights) that is applied on approval (`daimyoctl memory dream <store> [--since 7d] [--apply]`, or an approval in the phone inbox), or as soon as it is recorded when the dream was started with `autoApply`. Run on demand or as a schedule (§12.6). The dreamer is a platform agent, not an `Agent` object (§11.5): a claude-code harness on the server's `[harness.images].claude-code` image, mirrored into the org's platform row before a dream is admitted, with no attestation and no CR; every project resolves to it, and an `Agent` may not take the name `dreamer` (`ReservedAgentName`). It runs `[memory] dreamerModel` (the model alias, empty by default) under a model grant capped at `[memory] dreamerBudgetUsd` (default `0.25`), with a system prompt the server ships, the `files` tool group and the output schema `{candidates: [{path, action: write | delete, content?, note?}], error?}`. With no `dreamerModel` a dream that names no `agent` returns `422` (`no dreamer model configured`). `POST /v1/memory-stores/{store}:dream` (and MCP `memory_dream`) take an optional `agent` (`<project>/<agent>.<operation>`) that runs that agent as the dreamer instead, so a dream needs no model config then.
  A dream consolidates one namespace of the store. Without a `user` that is the shared one. With `user` (`--user <person>` on `daimyoctl memory dream`, `user` in the request body and in `memory_dream`), named as on the other memory requests by the person's `sub` or bare name, it is `users/<person>`: the dreamer is given that namespace's documents, and of the archived transcripts only the sessions that person owns and the tasks that person started, so nobody else's conversation reaches their memory. The turns are found in the task rows, a person's from the person (`sessions_owner_idx`, `tasks_starter_idx`, migration 0066), and each one's archive is read by its key; a finished turn whose archive is not there is logged and left out. Until 2026-11-24 they were found by listing the bucket under every mounting agent's prefix and reading the row of each object, so starting a dream or an observation cost the agent's whole history: 35 to 45 seconds a start in org `qa`, whose test agent had 25,000 tasks, for a person with five turns. The dream row and its API view record the namespace, approval writes the candidate set into it and nowhere else, and starting, reading and deciding the dream are authorized as `memory::dream` on that namespace, which the baseline policy keeps to its person. Added 2026-11-22: before it a dream could not reach a `perUser` store's documents at all. A memory agent's pod is not given the built-in MCP server, so a dreamer, checker or observer has no `ask_user` to call: nobody answers a dream, one that asks has failed it, and on 2026-11-24 two of 120 observers asked though their prompt forbids it.
  The dreamer reads by date: each document carries `updatedAt` (when its current version was written), each transcript `at`, and the input `now`; the system prompt tells it that the newer of a document line and a transcript wins, that a correction the person made in a conversation carries into every document and is never undone from an older transcript, and that a dated plan before `now` is history. `GET /v1/memory-stores/{store}/dreams?user=&limit=` lists the newest dreams of one namespace (at most 50, without candidate sets) under the same `memory::dream` authorization, so a scheduler can see whether a namespace was dreamed and which dream awaits review; MCP `memory_dream_get {dreamId}` reads one dream with its candidate set, as `GET /v1/memory-dreams/{dream}` does, so an agent can review it before `memory_dream_resolve`.
  A task or session reviews dreams as the person it acts for: it may list, read, approve and deny the dreams of a store of its own project that its revision mounts `access: write`, and only in the namespace that mount resolves for its caller, the one its sync writes (baseline `baseline-memory-task-dream`, which needs the store in `context.memory_write`, plus the engine's namespace check). It may not start one: `memory_dream` from a task or session is refused. Added 2026-11-23: before it every dream request from an agent was denied, so an agent could not take a person through a candidate set.
  The dreamer reads files, not one prompt. Starting a dream writes its input under `users/<person>/dreams/<dream>/` in the org bucket, where `<person>` is whoever started it and whom the dreamer's task runs as, and hands that prefix to the task as a file input at `/workspace/inputs/dream` (§11c.2): `documents/<path>` for every live document of the namespace, `conversations/<n>-<session|task>-<id>.md` for every conversation, `conversations/<n>-<kind>-<id>.tools.jsonl` beside a conversation that called tools, and `index.json`. The task's input is that index: `store`, `project`, `now`, `since?`, `instructions?`, `truncated?`, `dir`, `documents: [{path, file, updatedAt, bytes}]` and `conversations: [{file, kind, id, at, turns, bytes}]`, newest first. The built-in dreamer has the `files` tool group and nothing else, up to 2000 turns and a 4 h deadline; its prompt has it read every document and every conversation whole, oldest conversation first, keep notes in `/workspace/work/notes.md` and write each changed document to `/workspace/work/out/` before it answers, so a context that is summarized on the way loses nothing. Nothing is cut to fit a reader: a document, what a person said and what the agent answered are whole. The files are removed when the dream's result is recorded, and kept when the dream failed, so what the dreamer was given can be read. An agent named with `agent` gets the same input and file input.
  A conversation is built from the archived tasks of the agents that mount the store: the turns of one session together as one conversation, a task outside a session as its own, at most `memory_dream_transcripts` of them (1000; `truncated` says when there were more, a guard against a store with years of history and no `since`, not a size to fit). A turn is a `## turn N, ended <time>` heading, `user:` with the turn's input (`input (<principal>):` when a machine started it), `tool N:` for each tool call with its arguments cut at 300 characters, `tool N result:` or `tool N error:` with the result's summary, and `assistant:` for the agent's text. The conversation's tools file holds every call of every turn in full, one JSON line each (`{turn, n, name, args, ok, summary, result}`), and the last line of a turn that called tools names it. An opening of at least 200 bytes that a turn's input shares, as whole lines, with the turn before it is shown once (an application's standing preamble). A turn's archive is written when the turn ends, so a session that is still open is read up to its last finished turn, and `since` keeps the turns that ended after it.
  Changed 2026-11-23, twice. Before the first change a conversation was the raw `events.jsonl` or `transcript.jsonl`, which holds no turn input, so the dreamer never saw what the person said, and a closed session's turns appeared twice. Before the second the whole input was one JSON document in the prompt (`documents[].content`, `transcripts[].text`, each transcript at most 256 KiB and tool results left out): a day of one person's conversations made it 635 KB, the harness summarized its context, the documents were lost, and the dreamer answered an empty list.
  The dreamer's answer may carry `error`: why it could not do the work. That fails the dream with the reason; an empty `candidates` with no `error` means it read everything and found nothing to change. Added 2026-11-23: the empty list above was recorded as an applied dream that changed nothing.
  A candidate set is checked for lost facts before it can be applied. When the dreamer's task succeeds with a set that changes something, the dream moves `running` → `checking` and the engine starts one task of a second platform agent, `memory-checker` (reserved like `dreamer`; the same image, model, budget, `files` tools and limits, its own prompt; operation `check`). Its file input is the dream's own: the documents and conversations the dreamer read, plus the proposed bodies under `proposed/<path>` and the index `check.json` (`store`, `project`, `dir`, `documents: [{path, file}]`, `proposed: [{path, action, file?}]`, `conversations`). It reads the current version of every document the set rewrites or deletes line by line and answers `{lost: [{path, line, fact}], error?}`: each fact that is nowhere in the set after the change. A fact dropped because the person said it is wrong is not lost when a conversation shows that. When the list is empty the dream becomes a `candidate` as it is. When it is not, the engine adds to the candidate set a write of `kept.md`: each named line as it stands in the old document (the fact as the check worded it when it named no line the document has), under `## From <path>, kept <date>`, each line once, appended to the `kept.md` the set proposes or the store has; then the dream becomes a `candidate`. So a consolidation is never applied with a fact the check saw missing and is never held back by one, and the next dream, whose prompt says so, files those lines where they belong. A check that does not finish, or answers `error`, fails the dream: no set is applied unchecked. An auto-applied dream is applied when its check is recorded. A dream whose server has no `dreamerModel` (one run by a named `agent`) is not checked. `memory_dreams.check_task_id` (migration 0061) names the checker's task. Added 2026-11-23: the first consolidation of a real namespace (42 documents to 10) was read against its old documents by a model, which found 120 facts the new set no longer held, 105 of them in the 32 deleted files.
  The check accounts for every line. Besides `lost` the checker answers `ledger`: one row for each line of each rewritten or deleted document that is not blank and not a heading, `<path>:<line>: held <file>`, `<path>:<line>: lost` or `<path>:<line>: none` (the line states no fact), written to a file as it goes and named in the answer as a file value (§6.3). The engine keeps, as it keeps a line the check named, every such line that nothing vouches for: one whose row says `lost`, and one with no row or a row that does not read. Three things vouch for a line: a `held` or `none` row; standing word for word in a body the set writes; and being one of the lines every `kept.md` and every journal starts with. So a line the checker skipped is never lost by being skipped: it lands in `kept.md` and the next dream files it. A result with no ledger fails the dream, since nothing then says the check went line by line. Added 2026-11-23: two checked sets were read again by a second model and a mechanical search, which found eight facts the first check had let go in one (of 435 lines of deleted documents) and one clause and seven small details in the other.
  A memory agent's task is read only by the principal it runs as. The result of a dreamer, checker or observer task is a namespace's memory (the rewritten documents, the kept lines, the notes), and the default policy lets every user and service of an org read every task of it. The baseline rule `baseline-memory-agent-task` therefore forbids `task::read` on a task of `dreamer`, `memory-checker` or `memory-observer` to anyone but the task's owner (the person, `service:memory-upkeep`, or the task itself); it is a forbid, so no org policy opens it. `GET /v1/tasks/{id}`, its events and its artifacts answer `403`, and `GET /v1/tasks` leaves such a task out of the page. Anyone else reviews a dream through the dream routes, under `memory::dream`. A dream run by a named `agent` is that agent's ordinary task and is not covered. Added 2026-11-23: in org `qa` one person read another's dreamer task and got the twelve documents of its result, while the memory routes refused the same person that namespace with `403`. What this does not change: by the same default any user of an org reads any other user's ordinary tasks and session turns, unless the org's own policies narrow it.
  An applied dream can be undone as one. The apply records, per document it wrote, the version it replaced (none when the document did not exist) and the version it wrote. `POST /v1/memory-dreams/{dream}:revert` (MCP `memory_dream_resolve` with `decision: revert`) puts each of those documents back: the earlier version is restored as a new version, and a document the dream created is deleted. A document whose current version is no longer the one the dream wrote was changed since and is left as it is; the dream's `error` names it. Each step is an ordinary restore or delete under the caller's principal, authorized as `memory::dream` on the namespace plus the write or delete itself. The dream moves `applied` (or `failed`, when it stopped half applied and wrote something) → `reverting` → `reverted`; anything else is `409`, so a dream is reverted once. Added 2026-11-23, so that a dream applied without review can be taken back whole.
- **Upkeep.** The engine keeps a store with nobody asking: an agent gets it by mounting the store, and no application schedules anything. One loop under its own advisory lock (`LockKey::MemoryUpkeep`) looks at every store of every org every `[memory] upkeepIntervalSecs` (default 300) and starts what is due: a namespace's daily dream, or else an observation of it. With no `dreamerModel` no dream is due, and with no `observerModel` no observation.
  What is due is the daily dream. For each store whose `dream` setting is on, the loop takes the agents of the store's project that mount it and who talked to them in the last 30 days (the owner of a session's turns, or whoever started a task outside a session). When an agent mounts the store `perUser`, each such person's `users/<person>` namespace is a candidate; when one mounts it `shared`, the shared namespace is. A candidate is due when no dream of it that did not fail exists in the current upkeep day, none of the last two days is still pending, running or applying, and its last conversation ended after its last applied dream started (or no dream was ever applied to it). The upkeep day starts at the store's `dreamAt` in its `timezone`; a local time a clock change skips counts an hour later. The dream reads the conversations since the last applied dream started (all of them, for a first dream), runs as the person (a user principal with no group claims, as an auto-applied dream is approved) or, for the shared namespace, as the service principal `service:memory-upkeep`, and is started with `autoApply`, so it is applied when the dreamer answers and can be reverted as one. A dream of the day that failed is tried again after 30 minutes, at most three in a day. A run still `pending` after 15 minutes is recorded `failed` by the memory indexer's round: a start whose request was dropped before its task was admitted (its caller gave up waiting, or the server was stopped) would otherwise hold its namespace for those two days. On 2026-11-24 two starts of an eval run that outlasted their caller's 120 seconds were still `pending` four hours later. Any dream of the day counts, whoever started it, so an application that still starts its own is not doubled. A machine's own `users/<service>` namespace is not dreamed yet.
  An observation carries what was said into memory the same day, between dreams. For each store whose `observe` setting is on, a candidate namespace (as for the dream) is observed when its last conversation ended at least `observeAfterMinutes` ago, ended after its last applied run of either kind started, and no run of the last two days is still open; while its daily dream is due the dream is started instead, since it reads the same conversations. The platform agent `memory-observer` (operation `observe`; the memory agents' harness image, `[memory] observerModel` and `observerBudgetUsd`, default $1) is given the index a dreamer is given, with the conversations' turns since the last applied run (the last 24 hours when no run was ever applied), and answers `{entries: [{text, date, kind, about, conversation, unverified}], error?}`: one or two self-contained sentences per thing a conversation adds, with the calendar day it happened, a kind (`fact`, `preference`, `plan`, `event`, `decision`, `correction`, `result`), what it is about, the conversation file it comes from, and `unverified` when it rests only on what a tool or page said. The observer keeps its entries in a file as it reads, one JSON object a line, and names the file as `entries` (a file value, §6.3); the engine reads that text, or a JSON array, or the list itself, and a line that is no object fails the observation. Added 2026-11-24: of 30 observations of about 500 turns each, two failed `schema` with an answer that was a piece of the entries' JSON text and no object, as when a list is longer than the one answer a model gives. The engine appends each as one line, `- <date> [<kind>] <text> (about …; from <session|task> <id>; unverified)`, to the namespace's journal of the day, `journal/<yyyy-mm-dd>.md` by the store's upkeep `timezone`, creating it with a heading; a line the journal already has is not added again. That one write is the observation's candidate set, recorded in `memory_dreams` with `kind = 'observation'` (migration 0062) and from there on a dream in every respect: started as the person or `service:memory-upkeep` with `autoApply`, applied through the same path, revertible as one, its failure retried after 30 minutes at most three times a day. It is not checked for lost facts, because it removes nothing. An observer that notes nothing is applied with no change, so the same conversations are not observed again. An observation does not count as the day's dream: the daily dream reads the day's conversations again from the last applied dream on, files every journal line in the document it belongs in and deletes the journals it has filed. The runner gives a harness agent the three newest journal files in full after the index, each once per version (§11c.3, mount). `POST …:dream` takes `kind: "observation"` to start one by hand (no `agent`, no `instructions`), `GET …/dreams` lists dreams unless `kind=observation` is asked for, and a dream's view carries its `kind`. Added 2026-11-23: before it a fact said in one conversation reached another only if the agent wrote it during the turn or after the next night's dream.
  Settings: `{dream?: bool, dreamAt?: "HH:MM", timezone?: <IANA zone>, observe?: bool, observeAfterMinutes?: int}`. A store holds what it sets itself (`memory_stores.upkeep`, migration 0060; `upkeep` on `POST /v1/orgs/{org}/memory-stores`, replaced whole by `PATCH /v1/memory-stores/{store}` with `{upkeep}` under `memory::write`, and shown on the store), the server's `[memory.upkeep]` fills the rest, and what neither sets is `dream: true`, `dreamAt: "04:00"`, `timezone: "UTC"`, `observe` as `dream` (a store that turned its dream off to keep itself is not observed either unless it asks), `observeAfterMinutes: 10`. A `dreamAt` that is not `HH:MM` or a `timezone` that is not an IANA zone is `422`. Added 2026-11-23: before it a store was dreamed only when an application or a person started the dream.
- **Recall.** Memory documents hold what was worth keeping; recall searches what was said. Every finished turn of an agent whose spec mounts a memory store is read into `transcript_chunks` (migration 0063) by the memory indexer's round, under the same lock: the turn's text is `user: <what was asked>` and `assistant: <what was answered>` (`input (<who>):` for a machine's turn), cut and embedded as a memory document is, each chunk with the turn's end time, its agent, the conversation (the session id, or the task id outside a session) and its `owner`, the session's owner or whoever started the task. A task enters `transcript_queue` when it succeeds, by a trigger on `tasks` (migration 0065), so a turn an agent finished and a turn `sessions:import` filed are queued alike; the indexer reads the queue, and `transcript_turns` is the ledger of turns already read. Tool calls are not indexed. `POST /v1/recall:search` with `{query, limit?, since?, until?}` (`limit` at most 20, default 8; `since` and `until` a date or an RFC 3339 time) answers `{items: [{at, agent, kind, conversation, task, score, text}]}`, whole chunks, best first. Whose conversations are read is decided by the engine from the caller and never by the request: the owner is the caller, or for a task or session the person it acts for (§7.3). A user or service reads every agent's conversations with it. A task or session reads those of the agents of its project that mount a memory store its own agent mounts and policy lets it read (`memory::read` on the namespace its mount maps to, decided and audited as any memory read): the circle a dream of that store reads. Recall has no action of its own, because what is said to a store's agents is what the store is made from, so one rule keeps an agent from both. A task whose agent mounts no store is `422`; one that may read none of the stores its agent mounts is `403`. The sidecar's built-in MCP server serves it as `recall_search`, beside `memory_search`, when the pod mounts a store, and the note appended to a harness agent's system prompt says when to use it. Added 2026-11-23: of the first valid LongMemEval-S run's 28 memory answers the two wrong ones both asked for something the assistant had said, which no dream had kept.
  Ranking. Two passes over the chunks the caller may read, then an order. The text pass matches a chunk that holds any word of the question (stemmed, stop words dropped) and scores it by the sum of the inverse document frequency of the question's words it holds, so a rare word counts for more than a common one; equal scores go to the chunk that holds the words more often and closer together, then to the newer. The vector pass embeds the question behind `[memory] embeddingQueryPrefix` when that is set (the instruction an embedding model trained with one expects before a question; the chunks are embedded bare) and takes the nearest chunks by cosine. With `[memory] rerankModel`, a rerank alias of the gateway, the fifteen best of each pass are scored against the question by that cross-encoder and answered in its order with its score; a reranker that cannot be reached, has not answered in 8 seconds or leaves a passage unscored falls back to the next. Without one the passes are fused by reciprocal rank, ties to the newer, and `score` is the fused score. Measured 2026-11-24 on one person's index (4,774 chunks of 2,436 turns) with 85 questions written from 85 of its turns the way a person asks weeks later, counting a question as found when a chunk of its turn is among the first eight: the text pass ranked by frequency and closeness alone 36%, by rarity 72%; the vector pass bare 68%, with the instruction 75%; both fused 84% (first place 55%); reranked thirty from each pass 93% (first place 72%), and the same from the live server once released, where a search then took 6.2 seconds at the median, most of it the reranker's on a GPU that also served chat (its calls for the store's search, some forty chunks each, took 4.6 seconds at the median); reranked fifteen from each pass, which is what is built, 92% (first place 75%) from the live server at 2.4 seconds a search at the median and 8.4 at the 95th percentile. The first build ranked the text pass by frequency alone and fused: 68%, first place 39%. The vector pass is exact, here and in a store's search: it measures the question's vector against every chunk the caller may read, by pgvector's cosine distance, and no index stands in for them, so nothing is missed. An embedding is a `vector` of no fixed size (migration 0067; none when the embedder could not be reached), and `embedding_dims` beside it lets a chunk of another size than the question's be left out without its vector being read. Until 0067 an embedding was a `real[]` and the cosine was worked out in SQL: 0.6 seconds of a search for that person's 4,800 chunks on an idle database, and in proportion to a person's history from there. On a dev database 4,800 vectors of 1,024 dimensions took 4.5 seconds that way and 83 ms this way, with the same fifteen nearest.
  Pace. A round reads the queue oldest first in batches of the indexer's batch size, eight turns at the embedder at a time, batch after batch until it is empty or 20 seconds have passed, so a long history filed at once is read within minutes and the memory documents still get their turn each round. A queued turn the index does not want (its agent mounts no store, its conversation has no owner, or the ledger has it) only leaves the queue. An indexer queues once, when it starts, every finished turn the index would want and the ledger lacks: that is what reads in the history of an agent that came to mount a store after its turns had left the queue, at the next restart of the server. As first built (2026-11-23) the indexer had no queue and asked every round which finished tasks of mounting agents the ledger lacked; on aether, with 26,000 such tasks and nothing owed, that query took 4.7 seconds every 30 seconds and would have grown with every task. A turn read while the embedder could not be reached goes in with no vectors and is marked (`transcript_turns.embedded = false`, migration 0064); the round stops reading there, and a later round gives such turns their vectors, oldest first, stopping at the first one the embedder still cannot answer for. A turn never changes, so without this a turn read during an outage would be found by its words alone for good.
  Forgetting. `POST /v1/recall:forget` with `{conversation?, containing?, everything?}` takes out of recall the caller's own passages of that conversation, the passages whose text holds `containing` whatever its case (at least three characters), those that are both, or with `everything: true` alone all of them; naming nothing, or `everything` with something named, is `422`. It answers `{removed, keptOut}`: the chunks deleted, and the finished turns the index had not read yet that match and are entered in the ledger with no chunks, whole, so a forget that arrives before the indexer is not undone by it. A forgotten turn is never read in again. A person or a service forgets its own and nobody else's; a task or session is `403`, so an agent that was talked into it cannot empty a person's recall. Forgetting reaches recall only: the conversation stays in the task rows and the archive, a dream whose window still covers it reads it again, and a turn still running when the forget is made is not covered. Deleting a memory document does not forget the conversation it came from; whoever wants a fact gone deletes the document and forgets the passages.
- **External memory.** Any other memory system (mem0, Letta, Graphiti, a personal mnemo) can be attached as an `mcp` grant; Daimyo's memory stores are the built-in default, not a requirement.
### 11c.4 Mounts

Some files are too large or too shared to copy into a workspace: a media library, a document archive on NFS. `Agent.spec.mounts` attaches storage the cluster already has:

```yaml
mounts:
  - {name: media, claim: media-library}                                  # read-only
  - {name: exports, claim: agent-exports, readOnly: false, subPath: archivist}
```

- **What a mount is.** `claim` names a PersistentVolumeClaim in the org's task namespace (`<org>-tasks`), where the agent's pods run. Daimyo does not create, size or delete it: the cluster operator provisions the claim there, and that namespace boundary is the authorization — an org's agents can mount what was put in their org's task namespace and nothing else. `readOnly` defaults to `true`; `subPath` mounts one directory of the claim.
- **In the pod.** The launcher adds one `persistentVolumeClaim` volume per mount (`mnt-<name>`, the volume itself read-only when the mount is) and mounts it at `/mnt/<name>` in the agent container, and at the same path with the same access in the sidecar, which is what reads or writes a file a tool call names there (§9.6). No init container mounts it. It is outside `/workspace` on purpose: the journal and the workspace snapshot (§8.7, §11a.2) walk the workspace, and must never walk, archive or restore a claim. What an agent writes to a writable mount is therefore not part of a session's saved state, a fork, or a rewind.
- **Every pod of the agent.** One-shot tasks, session pods and the relaunched pods of durable tasks and sessions are all built by the same launcher path and all carry the mounts. A claim that does not exist, or that the node cannot attach, leaves the pod unschedulable or its containers uncreated, and the launch fails `start` after the readiness wait like any pod that never becomes ready (§8.3). A `ReadWriteOnce` claim can be held by one node's pods at a time; a claim shared by concurrent tasks needs `ReadOnlyMany` or `ReadWriteMany`.
- **Validation.** At most 8 mounts; `name` is a DNS label of at most 59 characters, unique within the agent; `claim` is a DNS subdomain; `subPath` is relative with no empty, `.` or `..` segment. The `mnt-` prefix belongs to mounts alone, so a mount cannot take another volume's name. A revision that breaks this is not `Ready`, with reason `MountInvalid`. The molecule harness refuses mounts (`HarnessUnsupported`: a wasm run has no pod), as it refuses memory mounts, and an `external` agent may not declare one (`ExternalAgentGrantDenied`). Sandboxes are built from a `SandboxClass`, not an `Agent`, and take none.
- **The agent is told.** `DAIMYO_MOUNTS` lists them (§13.3), and a harness agent's system prompt gains a `# Mounts` note naming each directory and whether it is read-only, after the memory note (§11c.3).
- **Not verified.** The pods run under Kata. A claim's filesystem reaches the guest through the runtime's shared filesystem, and the pod's `fsGroup` (65534) is not applied to volumes that do not support ownership management, NFS among them: whether uid 65534 can read a given export is the export's own configuration. Neither was exercised when this was written; the manifests are tested, a real claim is not.

## 12. Triggers and events

### 12.1 CloudEvents

| `type` | Emitted when |
|---|---|
| `daimyo.task.state.v1` | A task changes state: data `{state, reason}`, plus `message` on terminal states with a failure message and `blocked` on `needs_review` |
| `daimyo.task.event.v1` | An agent emits a progress event (§13.4) |
| `daimyo.task.artifact.v1` | An artifact is stored |
| `daimyo.task.graded.v1` | A grader scored a task's result (§6.4) |
| `daimyo.workflow.run.v1` | A workflow run changes state |
| `daimyo.workflow.step.v1` | A workflow step changes state |
| `daimyo.approval.v1` | An approval is created, resolved, or expires |
| `daimyo.sandbox.v1` | A sandbox changes state |
| `daimyo.session.v1` | A session changes state (§11a), or is rewound: data carries `rewound: {toTurn, restore, superseded: [{turn, task}]}` (§11a.7) |
| `daimyo.audit.v1` | An audit record is linked into the chain, with `publishAudit` on (§12.2) |

`source` is `/orgs/<org>/projects/<project>`, `subject` is the resource path (for example `agents/marrow/tasks/01J…`, `agents/marrow/sessions/01J…`, `workflows/release/runs/01J…`, `workflows/release/runs/01J…/steps/steps.deploy`, `approvals/01J…`), `id` is a ULID, extension `sequence` is the per-resource event sequence: it starts at 1 and increases with every event of the resource. A workflow run's state and step events share the run's sequence, as a task's state, progress and artifact events share the task's; a session's events take their position in the session's event log (§14.1).

### 12.2 Subjects and streams (per org account)

| Subject | Stream | Retention |
|---|---|---|
| `daimyo.<org>.tasks.<project>.<agent>.<task>.state` | `TASKS` | 24 hours, a copy |
| `daimyo.<org>.tasks.<project>.<agent>.<task>.event` | `TASKS` | 24 hours, a copy |
| `daimyo.<org>.workflows.<project>.<workflow>.<run>.>` | `WORKFLOWS` | 30 days |
| `daimyo.<org>.approvals.>` | `WORKFLOWS` | 30 days |
| `daimyo.<org>.ext.<name>` | `TRIGGERS` (work queue) | until acknowledged, max 7 days |
| `daimyo.<org>.sessions.<project>.<agent>.<session>` | `TASKS` | 24 hours, a copy |
| `daimyo.<org>.sessionlog.<session>` | `SESSIONLOG` | 24 hours, a copy |
| `daimyo.<org>.sandboxes.<sandbox>` | `TASKS` | 24 hours, a copy |
| `daimyo.<org>.audit` | `AUDIT` | off by default; 24 hours, a copy (the PostgreSQL hash chain, §15.2, stays the source of truth) |
| `daimyo.<org>.live.sessions.<session>` | none (core NATS) | none; lossy live deltas only |

Every durable subject Daimyo publishes lands in one of these streams; live subjects never do. `crates/daimyo-events/src/nats.rs::stream_configs(org)` is the sole definition of Daimyo-managed stream configurations. Its subjects must not overlap `daimyo.<org>.live.>`: the guard compares NATS tokens, with `*` matching exactly one token and terminal `>` matching one or more remaining tokens, rather than testing a sample session id. Broad subjects such as `daimyo.<org>.>` or `daimyo.*.>` are forbidden; `daimyo.<org>.tasks.>` is safe. Streams manually created by operators are outside Daimyo's management and this guarantee. Streams are named `<STREAM>-<org>` and deduplicate message IDs for at least two minutes; `TRIGGERS` deduplicates for 15 minutes, longer than the webhook timestamp window spans (§12.4). The engine creates missing streams and reconciles existing ones: when a stream's subjects, retention, max age or duplicate window differ from `stream_configs(org)` it is updated in place (other settings are kept), so new subjects reach running deployments without manual NATS changes.

The outbox publisher sets `Nats-Msg-Id` to the event ID so JetStream deduplicates republishes after a crash. It publishes due rows in id order and ensures each org's streams once per batch, and deletes each row in the batch JetStream acknowledged: the event stays in the stream and, except for the kinds named below, in its own table, so the outbox holds only events not yet published (a crash between the ack and the delete republishes the row, which JetStream drops). A row that fails to publish (no stream for its subject, a NATS error) never holds up the others: the publisher records the attempt and error on the row (`attempts`, `last_error`), logs it with the subject, and retries it after an exponential backoff (1 s doubling, capped at 5 minutes). A failure no retry can fix (an invalid subject or org, a payload that is not a CloudEvent, a message over the server's size limit) dead-letters the row on that first attempt: `dead_at` is set with the error, the row is never published or retried, and `daimyo_outbox_dead_rows_total{org}` (§15.4) counts it. Transient rows are never dropped; `outbox_failing_rows{org}` (§15.4) counts unpublished rows whose last attempt failed and are not dead. Subjects are built from escaped name tokens: any byte NATS cannot carry in a token (space, control and non-ASCII bytes, `.`, `*`, `>`) and the escape character `%` are written as `%XX`, so no name, such as a workflow name with a space, produces an invalid subject.

**Copies and originals.** `TASKS`, `SESSIONLOG` and `AUDIT` carry copies for live readers, so 24 hours is enough: the originals are in PostgreSQL. Task events are in `task_events`, session events in `session_events`, swarm events in `swarm_events`, costs in `budget_cost_entries`, state store changes in `state_versions`, machine events in `machine_journal` (the effects of the step that emitted them) and `machine_alerts`, and audit entries in the hash chain (§15.2). Two kinds have no full original: for a sandbox, PostgreSQL keeps the current state and not each change, and for a CRDT document it keeps the document's own history and not the notice. The deployment sets the 24 hours (`tasksMaxAge`, `auditMaxAge`); the code default is 30 days. `WORKFLOWS` is different: PostgreSQL keeps each run, its steps and their results, but the sequence of run events exists only in this stream, and a run's event view replays it from there.

**Switching a copy off.** Daimyo reads neither `AUDIT` nor `SESSIONLOG` itself, so `[nats.streams]` says whether they are written: `publishAudit` (default `false`, because nobody reads it and it was nearly half of all messages) and `publishSessionLog` (default `true`, because Pop's live streams follow sessions there). Off, the row is written to PostgreSQL as always and nothing is queued in the outbox; the stream stays and empties as its messages age out. Switched on again, the copy starts with the next entry: what happened in between is only in PostgreSQL. `Store::connect_with` puts the choice on every pooled connection (`daimyo.publish_audit`, `daimyo.publish_session_log`), and the insert that queues the copy checks it.

**Session log subject.** `daimyo.<org>.sessionlog.<session>` carries a session's whole durable log (§14.1), its own `daimyo.session.v1` events and every turn's task events, on one subject, so a consumer follows a session across turns with one filter. Unless `publishSessionLog` is off, each `session_events` row is queued on it exactly once, in the transaction that numbers the row and under the session row lock, with the CloudEvent `sequence` set to the row's log sequence: gap-free from 1 and the same number `GET /v1/sessions/{id}/events` uses as its SSE id. A copied task event keeps its CloudEvent `id` and body; only `sequence` changes from the task's numbering to the log's. The per-task and `sessions.` subjects are unchanged. The subject lives in its own `SESSIONLOG-<org>` stream because its messages reuse the ids of the events they copy and JetStream deduplicates `Nats-Msg-Id` stream-wide. Turn events reach the log as they commit: every task event of a session turn marks a session wake, and the session log pump (`SessionLogPump`, one replica at a time under its advisory lock, on the outbox role) copies that session's missing turn events in a transaction of its own, with a 30-second backstop over every `hot` session for lost wakes. The publisher keeps each log subject in outbox order: a row waits while an older live row on its subject is unacknowledged (backing off, or failed in the same batch), deferred to that row's next attempt rather than failed. So the stream order of a log subject is its `sequence` order.

The contract for consumers: the payload `sequence` is authoritative. Apply events in `sequence` order, drop any `sequence` already applied (a crash between ack and delete republishes, though the two-minute duplicate window normally absorbs it), and treat a jump past `last + 1` as a gap to fill from `GET /v1/sessions/{id}/events?after=<last>` (or `/events/recent?after=`); gaps occur only when a row is dead-lettered (a message over the server's size limit) or after the 30-day retention. To resume, either keep the JetStream stream sequence of the last applied message and start a consumer `ByStartSequence` at the next one with `filter_subject` set to the session's log subject, or replay `after=<last sequence>` over HTTP and then tail the subject from `DeliverPolicy::New`, dropping anything at or below the replayed cursor (the hand-off the task SSE uses).

### 12.3 Trigger consumer

One durable pull consumer per org on `TRIGGERS` and on task and workflow state subjects. For each message the consumer evaluates every `Agent` and `Workflow` trigger and every open `event_waits` row whose subject matches, using their CEL filters; it starts tasks and workflow runs with the message ID as idempotency key, completes matching event waits, commits, and only then acknowledges the message. Trigger and wait subjects (with NATS `*`/`>` wildcards for triggers, exact for waits) match the NATS subject the message arrived on, never the CloudEvent `subject` attribute: the attribute is a resource path (`agents/<agent>/tasks/<id>`) the publisher chooses. A trigger on `daimyo.<org>.tasks.<project>.<agent>.>` with filter `event.data.state == "succeeded"` fires when a task of that agent succeeds.

The triggers are read before messages are fetched. While they cannot be read, nothing is fetched, so messages stay in the stream without using up deliveries. An event for a trigger with `batchWindow` joins each batch once (`idempotency_keys`, scope `workflow_trigger_batches`), so a redelivery after the batch started its run opens no second one. A due batch is deleted in the transaction that stores its run.

A message has no limit on deliveries. From the tenth on, a message that fails is recorded in `trigger_failures` with its event, reason and number of deliveries, and is tried again every five minutes until it works or its stream's age limit removes it. The row goes away on success, or 30 days after the last failure. `daimyo_trigger_events_failing{org}` counts the rows. A message that waits for `onOverlap: queue` is not a failure and is not recorded.

### 12.6 Schedules

`Agent.spec.schedules[]` and `Workflow.spec.schedules[]`: `{name, cron, timezone (default UTC), input (CEL over {scheduledAt}), operation (agents only), endpoint?, overlap: skip|allow (default skip), jitter?}`.

- **Shape.** `name` is a DNS label, unique within the agent or workflow. `cron` is a 5-field POSIX expression (`minute hour day-of-month month day-of-week`; lists, ranges and steps allowed; names are not). `timezone` is an IANA name (`Europe/Zurich`); an unknown name, an DST-aware: a minute a spring-forward skips never fires, and a minute a fall-back repeats fires once at its earlier offset. An unparseable cron, a `jitter` outside `0s`–`1h`, or a schedule `input` that does not compile is `Ready=False` with reason `ScheduleInvalid` (a bad expression is `CelInvalid`). An agent schedule names an `operation` the agent serves; omitting it is `ScheduleInvalid`. `jitter` delays each fire by a deterministic offset in `[0, jitter)`, derived from the schedule and the slot, so replicas agree on it.
- **Mirroring.** The controller mirrors each entry into a `schedules` row (`org_id`, owner kind `agent`|`workflow`, owner name, schedule name, project, cron, timezone, input, operation, endpoint, overlap, jitter, `paused`, `next_fire_at`, `last_slot`). Nested entries have `source = spec`; reapplying or deleting an Agent/Workflow replaces or deletes only those rows, never standalone `source = resource` rows. `paused` and `last_slot` survive a re-apply of an entry that keeps the same name. `next_fire_at` is recomputed when the cron, timezone or jitter changes and otherwise kept, so an apply never skips or repeats a slot.
- **Firing.** One schedule loop per install runs under `LockKey::Schedules` (its own advisory lock, D17; the workflow timer loop keeps `LockKey::Timers`). The holder checks the lock with `AdvisoryLockGuard::lost()` and stops the round the moment the session no longer holds it. Each round claims due rows (`next_fire_at <= now`, `FOR UPDATE SKIP LOCKED`), fires each one, and commits. A fire creates the task or workflow run with idempotency key `schedule/<kind>/<owner>/<name>/<scheduledAt>` — `scheduledAt` is the slot in UTC, `YYYYMMDDTHHMMSSZ` — and trigger `{kind: schedule, by: schedule:<org>/<kind>/<owner>/<name>}`. The key is claimed in the same transaction as the run, so a second replica, a restart, or a crash between create and commit fires that slot once. The row's `next_fire_at` advances to the next slot after the one just taken before the transaction commits.
  Between rounds the holder waits for the earliest `next_fire_at`, a transactional `w:schedules` notification, or `[polling].backstopMs` (default 5000 ms), whichever comes first. Notifications invalidate the cached deadline; they do not claim rows or replace the lock and transaction checks. Workflow timers use the same deadline-aware pattern with `w:timers` and their earliest due timer.
- **Missed slots.** An outage does not replay. When the loop wakes and more than one slot has passed, only the most recent is fired; the skipped slots are counted (`daimyo_schedule_slots_skipped_total`) and never fire later. A schedule whose owner has no `Ready` revision (agents) or whose run fails admission records the slot as skipped and still advances, so one bad slot cannot stall the schedule.
- **Overlap.** `overlap: skip` (the default) does not start a fire while the previous task or workflow run from the same schedule is still non-terminal; the slot counts as skipped and `next_fire_at` advances. `overlap: allow` starts one anyway.
- **Input.** Nested schedule `input` remains CEL evaluated over `{scheduledAt}` (the slot as an RFC 3339 UTC string). An empty nested `input` starts a task with `{}` and a workflow run with `{}`. An evaluation that fails skips the slot. Standalone resource input is static JSON as described below, never CEL.
- **Principal.** Scheduled work runs as the service principal `schedule:<org>/<kind>/<owner>/<name>` (Cedar `Service`). A workflow schedule's principal carries its workflow's name, so baseline Cedar lets it start and read that workflow and read the runs it owns (§7.4, item 4). Other principals pass baseline admission the way any service principal does; an org `Policy` can `forbid` a schedule. `trigger.by` is that principal's `sub`.
- **Pause and run-now.** `POST /v1/orgs/{org}/schedules/{name}:pause` and `:resume` (body `{owner: <agent|workflow name>, kind: agent|workflow}`) stop and restart firing without changing the CR; a resume fires on the next future slot, not on the slots that passed while paused. `:run-now` starts one extra run immediately with idempotency key `schedule/<kind>/<owner>/<name>/manual/<ulid>`, outside the slot sequence, and does not move `next_fire_at`. Pause, resume and run-now authorize `schedule::pause`, `schedule::resume` and `schedule::run` on the named Schedule; reading schedules is `schedule::read`. All seven schedule actions are admin-only in the baseline; non-admin users and services need explicit Schedule policy permits.
- **Paused slots.** A slot that comes due while the schedule is paused is consumed unfired and counted once as `skipped_paused`, so a resume never counts it as missed.
- **Surfaces.** `GET /v1/orgs/{org}/schedules` lists both sources. Documents include `source` (`spec` or `resource`), `project`, and agent `target: {agent, operation, endpoint?}` (absent for workflows), with camelCase fields such as `nextFireAt`. `daimyoctl schedules ls|get|pause|resume|run-now` retain their arguments; list display includes source, project and target. MCP `schedules_list`.
- **Metrics.** `daimyo_schedule_fires_total{org,kind,result}` counts fires by result (`fired`, `skipped_overlap`, `skipped_paused`, `skipped_quota`, `skipped_missed`, `skipped_error`). `skipped_quota` is a run the org's concurrent-task quota refused (§8.2); the rejected task carries the quota message. `skipped_paused` counts each slot that came due while the schedule was paused. `daimyo_schedule_slots_skipped_total{org}` counts slots dropped by the missed-slot rule.

#### Standalone Schedule resources

An independent Schedule targets an existing agent operation in the same org and project, without modifying the Agent or creating a revision:

```yaml
apiVersion: daimyo.shdr.ch/v1alpha1
kind: Schedule
metadata:
  name: hourly
  namespace: org-personal
  labels:
    daimyo.shdr.ch/instance: home
spec:
  project: personal
  target:
    agent: echo
    operation: say
  cron: '0 7 * * *'
  timezone: America/Toronto
  input:
    message: hello
  overlap: skip
  jitter: 60s
```

`target.endpoint` defaults to `stable`, timezone to UTC, overlap to `skip`, jitter to zero, and omitted or null input to `{}`. Non-null `input` must be a JSON object, including arbitrary nested JSON; scalars and arrays are rejected. It is not a CEL expression. Each automatic fire merges the object with `scheduledAt`, the nominal slot as an RFC 3339 UTC string; the engine's value overwrites a supplied `scheduledAt`. Run-now uses the invocation time with the same precedence. Normal task admission validates the resulting object against the operation schema when firing.

Standalone rows keep `kind = agent`, `owner = target.agent`, `source = resource`; they do not introduce a `schedule` owner kind. The collision key remains `(org_id, kind, owner, name)`: nested and resource definitions cannot share it (API `409 Conflict`, CR `Ready=False` with `ScheduleConflict`). Schedule CR names are also unique across the org config namespace, even for different target agents or projects. The firing principal remains `schedule:<org>/agent/<agent>/<name>`; the signed task token retains `{kind: "schedule", by: "schedule:<org>/agent/<agent>/<name>"}`. There is no new token format or reserved `orion-` prefix.

Implementation-plan correction: the plan assumed a `service:schedule:` prefix in signed `trigger.by`. The existing `Principal::Service.sub()` returns its service ID unchanged, so actual schedule subjects and `trigger.by` begin with `schedule:`, without an extra `service:` prefix. Standalone schedules preserve that existing wire format rather than changing tokens to match the mistaken assumption.

Reapplying or deleting the target Agent preserves standalone definitions and their pause/history state. Missing agent or operation, a missing/unready resolved endpoint revision, or a target in another project makes the Schedule `Ready=False` and prevents firing; it does not delete it. The controller refreshes readiness when dependencies recover, schedules the next future slot rather than replaying unavailable slots, and preserves pause state. Retargeting atomically moves the stored definition without leaving two active copies; changing cadence recomputes its next fire.

Pause/history preservation applies to updates and retargeting of the same Schedule CR UID. Deleting and recreating a Schedule produces a new resource identity: its runtime state starts fresh, even if the name is reused. The authoritative new UID replaces any stale mirrored row left by a missed deletion event and may select a new project; an old UID's delayed deletion must not remove the recreated definition.

Managed endpoints are `PUT|PATCH|DELETE /v1/orgs/{org}/projects/{project}/schedules/{name}`. PUT takes the resource spec without `project` (supplied by the path), not a Kubernetes CR wrapper:

```json
{"target":{"agent":"echo","operation":"say"},"cron":"0 7 * * *","timezone":"America/Toronto","input":{"message":"hello"},"overlap":"skip","jitter":"60s"}
```

PATCH applies RFC 7396 merge patch to the live CR spec, not a possibly stale mirrored row; null removes optional fields. PUT/PATCH return `202 Accepted` with a ScheduleDoc after synchronous CR persistence; the controller updates the list asynchronously. DELETE returns `204 No Content`, also with asynchronous list removal. Writes use live ownership/resourceVersion/UID checks and never adopt an existing GitOps CR. API-managed CRs carry exactly `daimyo.shdr.ch/managed-by=api` and `daimyo.shdr.ch/instance=<installation>`; GitOps CRs use the installation label to participate in reconciliation but remain read-only to API definition writes. Runtime pause/resume/run-now remain separate from definition ownership.

API callers need the relevant named Schedule action. Creation and any change to target agent, operation or endpoint additionally require `agent::invoke` on the target Operation, using the caller's admission context, without creating a task or consuming budget during authoring. Updating a resource must authorize its existing identity and any new identity when retargeting. GitOps CR writes use Kubernetes RBAC, not API Cedar authoring checks; subsequent fires still pass ordinary task admission as the schedule service principal.

Use `daimyoctl schedules put hourly --org personal --project personal --file hourly.json`, `patch` with the same flags for a merge patch object, or `delete hourly --org personal --project personal`. Both file commands reject nonobject JSON before contacting the API; there is no adoption flag. Install the CRD before server startup and do not create resources during a mixed-version rollout; see `docs/ops/upgrades.md` for recovery restrictions.


### 12.4 Webhooks

`POST /v1/orgs/{org}/webhooks/{name}` accepts external events. Each webhook is declared in the `Org` spec with a verification method and a secret in OpenBao (read at key `token`). A verified body is published as a CloudEvent to `daimyo.<org>.ext.<name>`. Product CI and GitLab use this in v1.

- `hmacSha256`: the request carries `X-Daimyo-Timestamp: <Unix seconds>` and `X-Daimyo-Signature: sha256=<hex>`, the HMAC-SHA256 of `<timestamp>.<body>` (the timestamp header value exactly as sent, a `.`, then the raw body bytes). A missing or wrong signature, or a timestamp more than 5 minutes before or after the server clock, is `401 unauthenticated`.
- `gitlabToken`: `X-Gitlab-Token` must equal the secret (constant-time comparison). GitLab signs nothing, so there is no timestamp check; the token holder is trusted.

Replays start nothing. Each verified request is published with `Nats-Msg-Id` `webhook/<name>/<delivery>`, where the delivery is the hex signature (`hmacSha256`) or the SHA-256 of GitLab's `Idempotency-Key`, else `X-Gitlab-Event-UUID` (`gitlabToken`; a request with neither is not deduplicated). `TRIGGERS` deduplicates message IDs for 15 minutes, longer than the 10 minutes a signed timestamp stays acceptable, so a repeated delivery is `409 conflict` and nothing is published.

### 12.5 SSE

`GET /v1/tasks/{id}/events` and `GET /v1/workflow-runs/{id}/events` stream CloudEvents from JetStream. Each SSE `id` is the event `sequence`; reconnecting with `Last-Event-ID` resumes after that event.

## 13. Agent contract v1

### 13.1 Endpoints the agent container serves (port 8080)

| Endpoint | Requirement |
|---|---|
| `GET /readyz` | `200` once the agent can accept a task |
| `GET /status` | `{"state": "idle" | "busy"}` |
| `GET /.well-known/agent-card.json` | A2A agent card; operations must match the revision's operations (conformance check) |
| `POST /` | A2A 0.3.0 JSON-RPC: `message/stream`, `tasks/get`, `tasks/cancel`, `tasks/resubscribe` |

### 13.2 Input

Daimyo sends one `message/stream` per task. The message has a single data part:

```json
{
  "operation": "shape",
  "input": { "opportunity": "0550-renewal-command-center" },
  "task": {
    "id": "01J9Z8…",
    "org": "seven30", "project": "marrow", "agent": "marrow",
    "revision": "r-12", "configVersion": 7,
    "deadline": "2026-10-06T21:15:00Z",
    "trigger": { "kind": "api", "by": "user:shdrch" }
  }
}
```

### 13.3 Environment

No variable contains a secret.

| Variable | Value |
|---|---|
| `DAIMYO_TASK_ID` | The workload's id: the task id, or, in a session pod, the session id. A session pod also gets `DAIMYO_SESSION_ID` with the same session id. The two names stay as they are: agent images and the SDKs read them, so the session id appearing in `DAIMYO_TASK_ID` is a known remaining overload, not an identity the server reasons about |
| `DAIMYO_MODEL_BASE_URL` | `http://127.0.0.1:15001/v1` (OpenAI-compatible) |
| `DAIMYO_GIT_BASE_URL` | `http://127.0.0.1:15002` |
| `DAIMYO_API_URL` | `http://127.0.0.1:15003` |
| `DAIMYO_HTTP_<GRANT>_URL` | `http://127.0.0.1:15004/<grant>` per `http` grant, except an `internal` one (§9.6) |
| `DAIMYO_MCP_SERVERS` | JSON `[{"name": "<grant>", "url": "http://127.0.0.1:15006/<grant>/mcp"}]` for `mcp` grants (absent when none) |
| `DAIMYO_MOUNTS` | JSON `[{"name": "<mount>", "path": "/mnt/<mount>", "readOnly": true}]` for the agent's `mounts` (§11c.4); absent when none. The sidecar container gets the same value |
| `DAIMYO_WORKSPACE` | `/workspace` |
| `DAIMYO_CONFIG` | `/run/config/bundle.json` |
| `KUBECONFIG` | `/run/daimyo/kubeconfig` only with a `kubernetes` grant; one cluster at `http://127.0.0.1:15009`, no user credentials |
| `GIT_AUTHOR_NAME` | The agent's `git.author.name`, else the org's `git.author.name`, else `daimyo_<org>_<agent>` for a `perAgent` org; absent otherwise |
| `GIT_AUTHOR_EMAIL` | The agent's `git.author.email`, else the org's `git.author.email`, else `<agent>.<org>@daimyo.invalid` for a `perAgent` org (`git.identityEmailDomain` replaces the domain when set); absent otherwise |
| `GIT_COMMITTER_NAME` | Same as `GIT_AUTHOR_NAME` |
| `GIT_COMMITTER_EMAIL` | Same as `GIT_AUTHOR_EMAIL` |
| `DAIMYO_JOURNAL` | `1` when the pod journals its progress (§8.7); absent otherwise |
| `TRACEPARENT` | W3C trace context of the task's root span |

### 13.4 Output

Progress is sent as A2A `status-update` events whose data part is one event of the shared vocabulary:

| `type` | Fields |
|---|---|
| `text` | `text`, `msg?`, `block?` |
| `reasoning` | `text`, `msg?`, `block?` |
| `text_delta` | `msg`, `block`, `kind` (`text`, `reasoning`, `tool_args`, `tool_output`), `offset`, `text` |
| `tool_call` | `id`, `name`, `args`, `server?` (the MCP grant the call targets, §8.7) |
| `tool_result` | `id`, `ok`, `summary` |
| `file_change` | `path`, `kind` (`create`, `modify`, `delete`) |
| `artifact` | `name`, `uri` (after upload) |
| `checkpoint` | `label`, free-form `state` |
| `done` | `result` or `blocked` |

`AgentEvent::TextDelta` is `{msg: String, block: u32, kind, offset: u64, text: String}`, with `kind` serialized in snake_case. `msg` identifies a message and `block` a block within it; `offset` is the zero-based number of Unicode scalar values preceding this fragment, not UTF-8 bytes or UTF-16 code units. A final `Text` or `Reasoning` event may carry the same `msg` and `block` to replace the provisional block with its complete durable content. Those final fields are optional (`serde(default, skip_serializing_if = "Option::is_none")`), so older agents' untagged final events remain valid. Deltas are lossy hints, not a reconstruction or persistence contract: they are never inserted in the task/session event store, outbox, transcript, archive, or journal and never advance a durable sequence or count against event limits. For sessions only, the supervisor stamps the current turn and publishes them on core NATS (§11a); agents cannot supply or override that turn. Non-session tasks discard them.

The terminal A2A event carries the result as a data part: `{"result": {…}}`, validated against the output schema, or `{"blocked": {"reason": "…", "details": {…}}}`, which maps to `needs_review`. The `needs_review` state event carries the stored `blocked` object (§12.1), so a client following the stream needs no task fetch. A2A task state `failed` maps to run `failed` with reason `agent_error`, its data part's `message` kept as the task's failure message; a failed data part with `"reason": "budget"` (the agent's model budget ran out) maps to reason `budget` instead. A JSON-RPC error answer to `message/stream` is an agent-reported failure too (`agent_error`, with the error's message).

Artifacts larger than 256 KiB are uploaded with `PUT $DAIMYO_API_URL/v1/tasks/{id}/artifacts/{name}` (stored in the org bucket) and referenced by an `artifact` event; uploads are accepted until the task ends (§15.1). stdout and stderr are captured for debugging only and are never parsed as events.

### 13.5 Cancellation and deadline

The agent must stop work and emit a terminal event within 60 seconds of `tasks/cancel`. It receives its deadline in `task.deadline` and should finish before it; Daimyo enforces the deadline regardless (§8.5).

### 13.6 Operation kinds

The contract is identical for **agent** operations (an LLM loop) and **job** operations (deterministic commands, no model grant). The SDKs provide both modes.

### 13.7 SDKs and conformance

| Deliverable | v1 content |
|---|---|
| `sdk/python/daimyo-agent-sdk` | A2A 0.3.0 server on `a2a-sdk`; event emitter; Strands hook provider mapping model, tool, and result events to the vocabulary; config bundle loader; sandbox, artifact, and agent-call clients for `DAIMYO_API_URL`; job mode |
| `sdk/typescript/daimyo-agent-sdk` | The same contract for TypeScript agents, plus adapters for pi/omp and for Claude Code `--output-format stream-json` |
| `daimyoctl conformance <image>` | Runs the image locally with a fake Daimyo and sidecar; checks readiness, card/operation match, `message/stream` with a schema-valid result, `tasks/cancel` within 60 s, `tasks/resubscribe` (the replay reopens the task and carries every event and the terminal the original stream did; an event-less job agent passes on the task and its terminal), `/status`, and that no environment variable or mounted file in the agent container matches any granted secret. `--runtime kubernetes` runs the image in a pod beside `daimyo-sidecar conformance`, the real proxy over in-pod fakes with the canaries as in-memory grants (no grants file); in-cluster the kit dials the pod IP, elsewhere it port-forwards, which Kata pods may refuse (`--runtime-class` selects a runc class) |

**Live partial-output adapters.** TypeScript `fromPiOmp` and `fromClaudeStreamJson` yield ephemeral `text_delta` events (`msg`, `block`, `kind`, `offset`, `text`, §13.4). The message id is stable, `block` is the content-block index, and `offset` counts Unicode scalar values already emitted for that block. Claude Code runs with `--include-partial-messages`; omp partial output comes from `message_update` and `tool_execution_update`. Final `text` and `reasoning` events carry the corresponding `msg` and `block`.

The harness runner emits the first delta of each `(msg, block)` immediately regardless of chunk size. Subsequent chunks append to a pending buffer, which flushes after 50 ms from its first pending chunk or when its UTF-8 text reaches at least 1024 bytes, whichever comes first. Input chunks stay intact: the threshold is checked after appending and is a batching trigger, not a hard payload-size cap. The runner flushes pending content before the block's final event and at turn end. Deltas bypass task history, resubscribe replay, and the journal; the SDK's A2A stream pump wakes immediately when any event is emitted rather than waiting for its next periodic poll.

Each agent repository runs conformance in CI and records the outcome with `POST /v1/orgs/{org}/attestations` (body: image digest, contract version, result, conformance kit version, and the full kit report), authenticated as the CI principal. From M5, the controller marks a revision `Ready` only if its image digest has a passing, unrevoked attestation for its contract version. Each attestation records its `source`: `kit` when the post carries a full kit report (what `daimyoctl conformance --attest` posts), `manual` otherwise. An attestation is revoked with `POST /v1/orgs/{org}/attestations/{id}:revoke` (`daimyoctl attestations revoke`, the MCP tool `attestation_revoke`), see §6.2.

A calling agent (`calls`, §6.1) needs its children's results to pass `stream:<operation>`. The kit's fake Daimyo API answers each child call with the `--call-result` given for it, else with a sample of the callee's output schema when the spec's `calls` gives that schema, and otherwise refuses the call and names the `--call-result` it needs. It never answers with a made-up `{ok: true}` (`docs/ops/conformance-kit.md`).

The kit runs in-cluster as a Job in the org's `<org>-tasks` namespace. Its pod carries `daimyo.shdr.ch/conformance-kit: "true"`, and the conformance agent pods it creates carry `daimyo.shdr.ch/conformance-agent: "true"`; the chart's `allow-conformance-kit` NetworkPolicy admits the kit's ingress to those pods on 8080, in that namespace only (`docs/ops/conformance-kit.md`).

## 14. Interfaces

### 14.1 REST (JSON, `/v1`)

Task documents, including `GET /v1/tasks/{id}`, task list items, and tasks nested in session turns, include the required persisted `trigger: {kind, by}` recorded at admission. `kind` is `api`, `a2a`, `mcp`, `trigger`, `workflow`, or `schedule`; `by` is the originating principal subject. Automatic and manual agent schedule fires both use `{kind: "schedule", by: "schedule:<org>/agent/<agent>/<name>"}`. Existing task-read authorization still governs access. `daimyoctl` preserves this object in JSON output without changing human-readable list columns.

| Method | Path |
|---|---|
| `POST` | `/v1/orgs/{org}/projects` (body `{name, description?}`; `202`) |
| `DELETE` | `/v1/orgs/{org}/projects/{project}` (API-managed only; `202` with `{deleted: true}`) |
| `PUT`, `PATCH` | `/v1/orgs/{org}/projects/{project}/agents/{agent}` (`PUT`: complete camelCase `AgentSpec`; `PATCH`: RFC 7396 JSON Merge Patch; API-managed only for existing resources; `202` with `AgentView`, poll GET for readiness) |
| `DELETE` | `/v1/orgs/{org}/projects/{project}/agents/{agent}` (API-managed only; `202` with an `AgentView` snapshot) |
| `POST` | `/v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks` |
| `GET` | `/v1/tasks?org=&project=&agent=&state=&parent=&limit=&cursor=` (`parent` restricts to immediate delegated children without widening authorization) |
| `GET` | `/v1/me/orgs` (bearer auth, no org in the path: `{orgs: [{name, principal}]}` sorted by name, every org whose `Org.spec.issuers` authenticate the token, `principal` as rendered, e.g. `user:gh057`; a workload token lists only its own org; none admit it → `{orgs: []}`; a malformed, expired or badly signed token → `401`; no side effects) |
| `GET` | `/v1/tasks/{id}` |
| `GET` | `/v1/workload/parent` (workload identity only; active task and persisted child-call counts, §11a.8) |
| `GET` | `/v1/tasks/{id}/events` (SSE) |
| `POST` | `/v1/tasks/{id}:cancel` |
| `GET`, `PUT` | `/v1/tasks/{id}/artifacts/{name}` |
| `POST` | `/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs` |
| `GET` | `/v1/workflow-runs/{id}`, `/v1/workflow-runs/{id}/events` (SSE) |
| `POST` | `/v1/workflow-runs/{id}:cancel` |
| `GET` | `/v1/approvals?assignee=me&state=open` |
| `POST` | `/v1/approvals/{id}:resolve` (`note` for a tool approval's `deny`, §9.4) |
| `POST` | `/v1/tasks/{id}/tool-approvals` (park an `ask` tool call, §9.4) |
| `GET` | `/v1/tasks/{id}/tool-approvals/{approval}` (the sidecar's poll) |
| `POST` | `/v1/tasks/{id}/tool-calls` (audit one rule decision) |
| `POST` | `/v1/sessions/{id}/tool-approvals` (park an `ask` call for the running turn, §9.4) |
| `GET` | `/v1/sessions/{id}/tool-approvals/{approval}` (poll the original turn's approval) |
| `POST` | `/v1/sessions/{id}/tool-calls` (audit one rule decision for the running turn) |
| sandbox routes | §10.1 |
| `POST` | `/v1/orgs/{org}/webhooks/{name}` |
| `POST` | `/v1/orgs/{org}/attestations` |
| `GET` | `/v1/orgs/{org}/attestations?image=&limit=&cursor=` (newest first), `/v1/orgs/{org}/attestations/{id}` |
| `POST` | `/v1/orgs/{org}/attestations/{id}:revoke` |
| `GET` | `/v1/orgs/{org}/audit:verify` (§15.2) |
| `GET` | `/v1/orgs/{org}/agents?limit=&cursor=` (name order), `/v1/orgs/{org}/agents/{agent}` (with revisions, endpoints and operations: each operation's name and input and output schemas, from the `stable` revision) |
| `GET` | `/orgs/{org}/.well-known/openid-configuration`, `/orgs/{org}/jwks.json` |
| `POST` | `/orgs/{org}/token` (RFC 8693 token exchange, form-encoded, no bearer token; §7.6) |
| `POST` | `/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions` (body `{operation, endpoint?, idleTtl?, maxLifetime?, message?}`) |
| `GET` | `/v1/sessions?org=&agent=&state=&forkedFrom=`, `/v1/sessions/{id}` (the view carries `forkedFrom` and `forkedAtTurn`, §11a.7) |
| `POST` | `/v1/sessions/{id}/messages` (body `{input, interrupt?}`; returns the turn's task) |
| `GET` | `/v1/sessions/{id}/files/{path}` (one file's bytes, §11a), `/v1/sessions/{id}/files?path=&recursive=` (directory listing), `/v1/sessions/{id}/archive?path=` (tar of a directory) |
| `GET` | `/v1/sessions/{id}/events` (SSE across all turns; durable `id` = session-wide sequence). Durable frames replay the session's append-only event log: its `daimyo.session.v1` events, a `pending` `daimyo.task.state.v1` per queued turn (`data.turn` = turn number), and each turn's task events in turn order, each turn's in its own sequence. Events keep their stored ids, so replays and the published events deduplicate. Live `delta` and `ping` frames have no `id` and do not affect replay. A stored event reaches an open stream by a wake the appending transaction marks and the server publishes over core NATS after commit, fanned out from one process-wide subscription per replica, also shared with work-discovery wakes. SSE retains its own 30-second missed-wake re-read (§11a.6); this is separate from the configurable work-discovery backstop. |
| `POST` | `/v1/sessions/{id}:close`, `/v1/sessions/{id}:upgrade`, `/v1/sessions/{id}:fork` (body `{atTurn?, message?}`, §8.7, §11a.7), `/v1/sessions/{id}:warm` (no body; wakes a `cold` session without a message, §11a.2; `202` when it admits a cold session, `200` when already `hot`, `409` when `closed`), `/v1/sessions/{id}:rewind` (body `{toTurn, message?, restore?}`, §11a.7; `409` while a turn is running or queued, or the session is closed) |

An OpenAPI 3.1 document is generated from the Rust types and served at `/v1/openapi.json`; every operation documents its 4xx problem responses.

Agent views (REST list/get, MCP `agents_list`/`agent_get`, and `daimyoctl` JSON output) include `labels`, the Agent CR's complete `metadata.labels` string map; unlabeled agents return `{}`. Labels are mirrored separately from the revisioned spec, and a label-only edit or removal becomes visible without a new spec generation or compiled revision. Views also expose `sessions` from `spec.sessions` when configured: `{enabled, idleTtl?, maxLifetime?}` with duration strings. An absent block means sessions are disabled. Clients can discover thread agents by requiring both `labels["orion.shdr.ch/thread"]` (the operation to invoke) and `sessions.enabled == true`.

Agent views also include `trust` (`private` by default, or `external`), optional `model` (the primary `spec.harness.model` alias), `calls` (the declared operation targets, default `[]`), and `grants` (default `[]`). Each grant is exactly `{name, kind}`, where kind is `model`, `git`, `http`, `mcp`, `s3`, `tunnel`, or `kubernetes`; no grant configuration, URL, URL credentials, secret reference, or harness prompt is exposed. Image-based agents omit `model`. API-managed PUT/PATCH/DELETE responses use the same summary. `daimyoctl agents ls` includes a `TRUST` column; its JSON output preserves these fields.

A request that names no org (no `/v1/orgs/{org}` segment, no `?org=`, no task or resource id that names one) takes the one org that trusts the token's issuer and accepts its claims, as `/mcp` does (§14.3). No such org is `401`; several are `422` with reason `org-required`, and the caller names one with `?org=`. `GET /v1/approvals?assignee=me&state=open` and the memory-store routes work this way.

### 14.2 A2A

Each agent is reachable at `/a2a/{org}/{project}/{agent}` with a card generated from its `stable` revision (one A2A skill per operation). `message/send` and `message/stream` create a task (the message data part must carry `operation` and `input`); `tasks/get`, `tasks/cancel`, and `tasks/resubscribe` map to the task. The A2A task ID is the task ID. For agents with sessions enabled, a message carrying a `contextId` is a turn of the session with that id (a new `contextId` creates the session), so any A2A client gets sessions without extensions. The task's `contextId` is always the session id, so the session is addressable at `GET /v1/sessions/{id}`; a client-chosen `contextId` (a UUID, from a client that mints its own) maps to the session it created on later messages, per principal and agent, and a message may send either id.

### 14.3 MCP

Streamable HTTP endpoint `/mcp`, authenticated like the REST API. Tools: `agents_list`, `agent_get`, `task_create`, `task_get`, `task_cancel`, `task_events_tail`, `session_create`, `session_send` (optionally waits up to 30 s for the turn's result; `timedOut: true` says the wait ran out with the turn still running), `session_events_tail`, `sessions_list`, `session_close`, `session_warm` (warms a cold session without sending a message, §11a.2), `session_rewind` and `session_fork` (§11a.7), `workflow_start`, `workflow_run_get`, `approvals_list`, `approval_resolve` (by `approvalId`), `sandbox_create`, `sandbox_exec`, `sandbox_read_file`, `sandbox_write_file`, `sandbox_delete`, `schedules_list`, `files_upload` (stores an inline base64 body to the 10 MiB cap, else answers with the presigned PUT), `files_list`, `files_get`, `files_delete`. The same tools are the agent's built-in MCP server (stdio, loopback), minus `task_create` and `session_create`, which a task must not start for itself.

Configuration tools: `project_create` creates an API-managed Project; `agent_create` creates or replaces an API-managed Agent through PUT; `agent_update` uses PUT by default or JSON Merge Patch when `patch=true`; `agent_delete` deletes an API-managed Agent. All use the REST ownership and asynchronous compilation rules in §6.1.

The endpoint is stateless (no `Mcp-Session-Id`; every tool is request-scoped, so any `daimyo-server` replica answers any request) and accepts only `Host` values from the `publicBaseUrl` host, loopback, the `apiUpstream` Service DNS names and `mcpAllowedHosts`, refusing others with 403 as DNS-rebinding protection.

`/mcp` has no org in its path, so the server resolves the org the token is verified against, in order: the `X-Daimyo-Org` header, the `?org=` query parameter, the org a Daimyo task token's `iss` names, and otherwise the one org that trusts the token's issuer and accepts its claims. When none of these resolves an org (or several orgs accept the token), the answer is 401 with detail `no organization: send X-Daimyo-Org or ?org=`; a token that fails verification for the resolved org gets the usual 401 with the RFC 9728 challenge.

The connection then acts in that one org and says so: the server instructions name the caller and its org, every tool's `org` argument is optional and documented as defaulting to it, and a call that leaves `org` out, null or empty acts in it. A call naming another org is refused (`policy-denied`), as REST refuses it, with detail ``the request names an organization the caller is not in; the caller is in `<org>` ``.

### 14.4 `daimyoctl`

`daimyoctl login` (OIDC device flow against the org issuer), `daimyoctl agents ls|get`, `daimyoctl run <org>/<project>/<agent>.<op> -f input.json [--follow]`, `daimyoctl tasks ls|get|events|cancel`, `daimyoctl chat <org>/<project>/<agent>.<op>` (interactive session; `--session <id>` to continue one), `daimyoctl sessions ls|get|close|upgrade|fork|rewind` (`ls --forked-from`, `fork --at-turn --message`, `rewind --to-turn --restore --message`, §11a.7), `daimyoctl workflows start|get|events|cancel`, `daimyoctl approvals ls|resolve`, `daimyoctl sandbox create|exec|cp|rm`, `daimyoctl conformance <image>`, `daimyoctl audit verify <org>`, `daimyoctl schedules ls|get|pause|resume|run-now`.

Configuration commands: `daimyoctl agents apply -f <spec.json>` applies a complete Agent spec, `daimyoctl agents delete` deletes an API-managed Agent, and `daimyoctl projects create` creates an API-managed Project. They use the REST write routes and do not adopt GitOps-managed resources.

## 15. Observability, audit, archive, quality loop

### 15.1 Task archive

On every terminal state the engine writes `tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/` in the org bucket: `task.json` (task row, revision, resolved config bundle, grants issued without secrets, cost, timings, failure reason), `events.jsonl.zst` (all CloudEvents, JSON Lines compressed with zstd; an archive written before 2026-12-01 holds plain `events.jsonl`, and readers take either), `input.json`, `result.json`, and stored artifacts. The archive is written once, so a task takes artifacts only until it ends: a `PUT …/artifacts/{name}` on a terminal task is rejected with `409 conflict` (an upload that finishes after the task ended is deleted again). The task's **fingerprint** is the revision's content hash, which covers the image digest and the resolved config bundle; tasks with equal fingerprints and inputs are directly comparable. Archive objects are retained 365 days; artifacts 180 days.

When a session closes (§11a.2) the engine writes `sessions/<project>/<agent>/<yyyy>/<mm>/<session_id>/` in the org bucket: `session.json` (session row, pinned revision, owner, last workspace and checkpoint, turns with their task ids and end states) and `transcript.jsonl.zst` (the session's event log, exactly as `GET /v1/sessions/{id}/events` replays it, compressed like `events.jsonl.zst`). Each turn keeps its own task archive.

Past conversations that happened elsewhere are filed with `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/sessions:import` (body `{operation, sessions: [{createdAt, endedAt?, turns: [{at, prompt, reply}]}]}`; at most 200 sessions, 500 turns each, 256 KiB per prompt or reply; a turn's `at` may not precede the turn or session start before it nor follow the session's end, which defaults to the last turn's `at`). Each entry becomes a `closed` session owned by the caller, with the times it had and one `succeeded` task per turn (input `{prompt}`, result `{text}`, one `text` event with the reply), archived as lived turns and sessions are. Nothing runs: no pod, no model call, no grant. It is authorized as `session::create` on the agent's operation, the owner is never taken from the request, and the agent must serve sessions. Answers `201 {sessions: [{id, createdAt, turns}]}` in request order. Added 2026-11-23, so a person's earlier history, or a test history, reaches what reads sessions afterwards (the dreamer, §11c.3).

### 15.2 Audit

Every mutation and admission decision appends an `audit` row: timestamp, org, principal, `act` chain, action, resource, decision, policy IDs, request ID, and `prev_hash`/`hash`, forming a hash chain per org. A collection read (a list) is one admission decision: it appends one row whatever its page holds, with the collection as its resource (`orgs/<org>/schedules`) and the counts of rows shown and withheld in `detail`; the rows it filters are judged without writing rows of their own. `hash` is SHA-256 over the previous hash's hex followed by the canonical record: the row without `id`, `prev_hash` and `hash`, rendered as JSON with no whitespace and object keys sorted recursively by UTF-16 code unit (RFC 8785 style), so neither map insertion order nor jsonb's key order changes it. `chain_version` records the hashing scheme: 2 is canonical JSON; rows written as version 1 (insertion-ordered JSON, which could not be verified once read back) are rehashed once by the schema owner on migration.

The table is append-only: the application roles hold only `SELECT` and `INSERT` on `audit`, and a trigger refuses `UPDATE`, `DELETE` and `TRUNCATE` from any role; only the table owner can disable it. The hash is unkeyed (no per-org HMAC): append-only grants and the trigger stop the application from rewriting history, and the daily export to the org bucket is the external copy against which an owner-level rewrite is detected.

`GET /v1/orgs/{org}/audit:verify` (and `daimyoctl audit verify <org>`) verifies the org's whole chain on demand and returns `ok`, the number of records checked, and the first record that breaks the chain (its index in the org's chain, `audit.id` and reason). It requires `audit::verify` on the `Org`, which no baseline policy grants: org admins get it from an org `Policy`.

The `resource` of an audit row is the audited resource's path in the form `orgs/<org>/<kind>/<id>`, the form Cedar sees. File and memory rows are written in that form, and every file and memory write or delete names its operation in `detail.op`.

A daily job at 00:15 UTC exports the previous day's records to `audit/<yyyy>/<mm>/<dd>.jsonl.zst` (JSON Lines compressed with zstd; days exported before 2026-12-01 are plain `.jsonl`) and verifies the day's segment against the last hash before it. Every replica runs the job; each (org, day) export holds a transaction-scoped advisory lock and records itself in `audit_exports`, so exactly one replica writes each day and the others skip it. An export holds one page of rows at a time, verifies and compresses it, then reads the next page, so only the compressed archive grows with the day. A compressed archive over 512 MiB fails the export before the upload, and the day stays unexported.

### 15.3 Quality loop (v1 subset)

- **Versioning:** revisions + config bundles + fingerprints (above).
- **Offline evaluation:** a dataset is a JSON Lines file in the org bucket; an evaluation is a `Workflow` that `map`s an operation over the dataset and runs an evaluator operation (an agent or job image, e.g. Strands Evals) on each output; scores are stored as task results and compared by fingerprint. `GET /v1/workflow-runs/{id}` lists the run's `stepTasks`: for each task an `agent` step started, its step path, task, agent, the endpoint it was admitted on, the revision it pinned, and that revision's `fingerprint`. `daimyoctl eval compare` attributes each score to the fingerprint its endpoint's tasks actually ran in that run, not to what the endpoint resolves to now; an endpoint that ran revisions of different content within the run (a canary split, a move mid-run) is rejected.
- **Canary endpoints:** `Agent.spec.endpoints.canary` with `weight` routes that share of new tasks to another revision.

### 15.4 Telemetry

- Traces: OpenTelemetry OTLP/HTTP to aether's collector (`[otel] endpoint`); the server installs one subscriber that both logs and exports. Root span `task` per task, started at admission with a trace id and span id derived from the task id (the first 24 bytes of SHA-256 of `daimyo.task.trace/<task id>`), so the supervisor, an adopter on another replica and the pod all name the same trace without storing it; the root links to the admitting request's span. Its `traceparent` goes on every A2A request and into `TRACEPARENT` for the agent and the sidecar. The sidecar opens a span per proxied call, child of the caller's `traceparent` (else of `TRACEPARENT`), forwards that span's `traceparent` upstream, and exports to `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT`, which the launcher sets from `[otel] endpoint`.
- Metrics (Prometheus, prefix `daimyo_`): `tasks_total{org,project,agent,state,reason}`, `task_duration_seconds`, `admission_rejections_total{limit}` (`org`, `project`, `agent` quotas, `budget`, `sessions`), `active_tasks{org}`, `active_sandboxes{org}`, `spend_usd_total{org,project,agent}` (USD, fractional), `lease_adoptions_total{result}` (`adopted`, `missed`), `session_snapshots_total{org,outcome}` (`saved`, `failed`, `timed_out`), `session_evictions_total{org,result}` (`evicted`, or `canceled` when a message re-admitted the stamped session, §11a.2), `session_cold_resume_seconds{org,workspace,trigger}` (histogram, buckets spanning 0.5–180 s: the span from the cold→hot transition that woke a session to the first agent event of the resumed pod's first turn, or, when a `:warm` has no turn, to the pod being ready; `trigger` is `message` for a queued message and `warm` for the `:warm`, and `workspace` is the size bucket of the restored workspace — the journal chain's saved size, else the saved snapshot's — in `empty`, `lt_10mb`, `lt_100mb`, `lt_1gb`, `ge_1gb`, so launch cost can be read against the bytes it restores. Only real cold resumes are counted: a fresh session create is born `hot` and never stamped, and a turn on an already-hot session never is; a fork's first message is one — the fork was born `cold` and resumes its copied journal (§8.7)), `outbox_lag_seconds{org}` (commit to JetStream ack, per published row), `outbox_failing_rows{org}`, `trigger_events_failing{org}` (§12.3), `trigger_consumer_pending{org}`, `workflow_steps_total{type,state}` (per published step event), `approvals_open{org}`, `outcome_grades_total{org,verdict}` (`passed`, `failed`; one per grade, §6.4), `token_exchanges_total{org,result}` (one per request the org's token endpoint answered: `issued`, or the error code it refused with, §7.6). The gauges are refreshed from the store and JetStream on every scrape. The chart annotates server pods with `prometheus.io/scrape` and can create a Prometheus Operator `ServiceMonitor` (`metrics.serviceMonitor.enabled`).
- **Launch stages.** `launch_stage_seconds{org,agent,workload,stage}` (histogram, buckets spanning 50 ms–300 s) records where each launch that reached readiness spent its time, one observation per stage. `workload` is `task` for a one-shot task, `session` for a session pod with nothing to restore, and `resume` for a session pod that restores a saved workspace or a journal before the agent starts. The Kata backend reports six stages from its readiness poll, so each is known to the poll's 250 ms: `create` (the Secret, ConfigMap and pod written), `schedule` (the pod waiting for a node), `sandbox` (the node booting the VM and giving the pod its network), `init` (init containers: restore, input and memory fetch, the sidecar starting), `containers` (the agent container starting and the sidecar reporting ready) and `ready` (the agent answering `/readyz`). Two milestones passed between polls are stamped together: the earlier stage takes the span and the later one zero. Session pods report these stages too. The task and session supervisors add `prepare` (grants minted, inputs presigned, memory mounts resolved, before the backend is called) and `total`: for a one-shot task the whole launch, capacity and transport retries included; for a session pod the attempt that reached readiness, since a failed attempt is retried by the supervisor loop and reports nothing. A launch that never reaches readiness reports nothing; its wait shows on the task's `starting` event (§8.3). Molecule runs report only `prepare` and `total`.
- **Cold resume stages.** `session_cold_resume_stage_seconds{org,agent,trigger,stage}` (histogram, the cold-resume buckets) splits each cold resume that `session_cold_resume_seconds` counts into `claim` (from the cold→hot transition until a supervisor starts the launch that serves it), `launch` (from there until the resumed pod is ready, launch retries included; `launch_stage_seconds{workload="resume"}` splits the successful attempt further) and `first_event` (from the pod being ready until the first agent event of its first turn: the message delivered, the harness starting and the model producing output). A `:warm` resume ends when the pod is ready and reports no `first_event`. The stages add up to the whole span.
- **Snapshot failure reasons.** `session_snapshot_failures_total{org,reason}` counts each failed workspace-save attempt, including preparation before exec. Reasons are bounded stages: `session` (session id), `bucket` (org/storage lookup), `presign` (PUT URL), `exec` (sidecar command), `timeout` (exec deadline), `result` (missing/invalid result), and `record` (persisting the workspace reference). Error details stay in logs, not metric labels. The existing `session_snapshots_total{org,outcome}` keeps its sidecar-exec outcome semantics; early preparation failures are visible in the new counter.
- **Dead letters and hot sessions.** `outbox_dead_rows_total{org}` counts rows the publisher dead-lettered (§12.2). `active_sessions{org}` (hot sessions) is read from the store on every scrape, like the other store-derived gauges, so every replica reports the org's true count.
- Logs: JSON, one flat object per line: `timestamp`, `level`, `target`, `message`, the event's fields and the fields of its enclosing spans. Task-scoped spans carry `org`, `project`, `agent`, `task_id`, `trace_id`.

## 16. Errors

API errors are RFC 9457 `application/problem+json` with `type` URIs under `https://daimyo.home.shdr.ch/errors/`:

| `type` | HTTP | Extra fields |
|---|---|---|
| `unauthenticated` | 401 | — |
| `policy-denied` | 403 | `policies` |
| `not-found` | 404 | — |
| `invalid-input` | 422 | `errors` (JSON Schema validation output) |
| `image-not-allowed` | 400 | — (a sandbox create named an image its class does not allow, §10.1) |
| `payload-too-large` | 413 | — (the request's Content-Length exceeds the route's body cap) |
| `idempotency-key-reused` | 422 | — |
| `revision-not-ready` | 409 | `conditions` |
| `conflict` | 409 | — |
| `quota-exceeded` | 429 | `limit`, `retry_after` |
| `budget-exceeded` | 402 | `scope`, `remainingUsd` |
| `unavailable` | 503 | `retry_after` |
| `internal` | 500 | — (the request's handler panicked) |

## 17. Defaults and limits

| Setting | Default | Maximum |
|---|---|---|
| Task deadline | 1 h | 8 h |
| Concurrent tasks per org | 10 | `Org.spec.quotas` |
| Concurrent sandboxes per org | 10 | `Org.spec.quotas` |
| Concurrent hot sessions per org | 5 | `Org.spec.quotas.concurrentSessions`; at the limit the least-recently-used idle hot session is evicted to cold (§11a.2), and only an all-busy org rejects with `quota-exceeded` |
| Session idle TTL | 10 min | 24 h |
| Session max lifetime | 7 d | 30 d |
| Saved session workspace | — | 5 GiB |
| Session history sent on resume | — | 256 KiB |
| Sandbox TTL | 1 h | 24 h |
| Inline result size | — | 1 MiB |
| Event size / count per task | — | 64 KiB / 50,000 |
| Artifact size | — | 1 GiB |
| Workspace volume | 2 GiB | 20 GiB |
| Approval timeout | 72 h | 30 d |
| Tool approval timeout | 10 min | the task's deadline |
| Tool approval park request body (arguments included) | — | 2 MiB (413 `payload-too-large`; the sidecar refuses the call before sending it) |
| Outcome iterations | 3 | 10 |
| Outcome rubric | — | 64 KiB |
| Workflow run timeout | 24 h | 30 d |
| Workflow stream retention | 30 d | — |
| Task, session log and audit stream retention | 24 h (as deployed; the code default is 30 d) | — |
| Archive / artifact retention | 365 d / 180 d | — |
| Org file object size | — | 1 GiB |
| Session / sandbox file PUT body | — | 1 GiB (Content-Length over cap: 413; streaming overrun: 503 `unavailable`, partial file possible) |
| Session workspace pod-handle wait | 60 s | `EngineConfig.session_pod_wait` |
| Org files total | — | 100 GiB / 100,000 objects |
| File inputs per task | — | 32 entries / 1 GiB |
| File `expiresAt` | — | 30 d |
| MCP inline file upload | — | 10 MiB |
| Tool file (`$file`, `$out`, §9.6) | — | 1 GiB per call; one transfer 5 min |
| Mounts per agent (§11c.4) | — | 8 |

A requested task deadline must be greater than zero and at most the maximum; anything else is `invalid-input` (422), never clamped. An operation's `deadline` still shortens a longer requested one.

Live `text_delta` events are excluded from the event size/count limits (64 KiB / 50,000) and never fail a task with reason `limits`. Final durable events retain these limits; dropping a live delta has no effect on task accounting or results.

## 18. Deployment and operations

### 18.1 Topology on aether

| Namespace | Tier | Contents |
|---|---|---|
| `daimyo-system` | `platform` | `daimyo-server` (2 replicas), CNPG cluster `daimyo-pg` (2 instances), NATS (3 replicas, JetStream), Helm-managed |
| `org-<org>` | `guest` | The org's CRDs, schema ConfigMaps; written by the org's repos via GitLab Agent `ci_access`, and API-managed Agents/Projects by `daimyo-server` |
| `<org>-tasks` | `sandbox` | Task pods and sandbox pods (Kata), grants Secrets |

Task namespaces use aether's existing `sandbox` tier (Kata required, no standing credentials). The chart's pre-pull DaemonSet (`prepull.enabled`, on by default) pulls the sidecar image, every `[harness.images]` entry and every `prepull.images` entry (per-agent `harness.image` overrides) onto each node ahead of the first agent pod, using the launcher's `imagePullSecrets`; a new digest rolls it. See `docs/ops/upgrades.md`. The tier's egress declarations for each `<org>-tasks` namespace list LiteLLM, GitLab, package registries, and the org's staging domains (`*.seven30.dev` for Seven30). Daimyo builds no egress feature of its own in v1 (D5).

API exposure: cluster DNS `daimyo-api.daimyo-system.svc` for in-cluster callers on the host; `https://daimyo.home.shdr.ch` through the LAN Caddy for vcluster callers (added to the vcluster SNI allowlist) and humans.

Multiple installs per cluster (production in `daimyo-system` beside disposable e2e releases) are supported through instance labels. Each install's config controller has an instance name (server config `controller.instance`, Helm value `config.controller.instance`, defaulting to the release fullname) and watches only Daimyo CRs labelled `daimyo.shdr.ch/instance: <instance>`; CRs without its label are ignored, never mirrored, status-patched or deleted from its store. The CRDs stay cluster-scoped and shared by every install, so CRD upgrades must stay compatible with every install on the cluster.

An org-scoped CR (every kind but `Org`) is refused unless its org is one this install serves: the `Org` exists and carries this install's instance label. A refused CR is `Ready=False` with reason `OrgNotServed`, nothing is written to the store, and its reconcile waits and is retried until the org appears. So a disposable install's `Policy` in its own `org-*` namespace cannot reach another install's store.

### 18.2 RBAC for `daimyo-server`

- Read/watch the Daimyo CRDs in `org-*` namespaces; patch their status; patch the metadata of `Org`s (the deletion finalizer, §6.1).
- In each org config namespace: `configmaps` get/list/watch, so `systemPrompt.configMap` and `configmap://` schema refs resolve; `agents` and `projects` create/patch/update/delete for API-managed writes. These write verbs are granted by namespaced Roles only, never the ClusterRole; no other configuration kinds gain write permissions. Ownership labels are enforced by the API, not Kubernetes RBAC.
- In `*-tasks` namespaces only: `pods` create/get/list/watch/delete, `pods/exec` create/get (exec runs over a WebSocket, an HTTP GET), `pods/log` get, `secrets` create/get/delete, `configmaps` create/get/delete. Setting `priorityClassName` on a pod needs no extra permission: the class is a name on the pod, not a resource the server reads.
- No cluster-admin; no access to other namespaces.

### 18.3 External dependencies and the aether changes they need

| Dependency | Change |
|---|---|
| Namespaces | Contracts for `daimyo-system`, `org-seven30`, `org-attaining`, `org-personal`, `seven30-tasks`, `attaining-tasks`, `personal-tasks` |
| GitLab Agent | `ci_access` grants from each org's agent repos to its `org-<org>` namespace |
| OpenBao | Kubernetes auth role for `daimyo-server` (see below); KV `orgs/<org>/…`; Transit keys `daimyo-<org>` |
| Keycloak | Client `daimyo` (public, device flow) in each org realm; audience mapper `daimyo` |
| GitLab | Trust of GitLab CI ID tokens via `Org.spec.issuers`; one bot account per org with minimal memberships |
| LiteLLM | An admin key for the broker scoped to key management |
| S3 | Buckets `daimyo-<org>` with lifecycle rules per §17 |
| Caddy / vcluster | Route `daimyo.home.shdr.ch`; add it to `seven30-egress-external` SNI allowlist |
| Sandbox network policy | Egress from swarm sandbox pods (`daimyo.shdr.ch/swarm-sandbox: "true"`) in each `<org>-tasks` to the git listener only (`daimyo-api` Service port `git`, 8082; `[sandbox.gitProxy]`, §10.3); other sandbox pods get none |
| OTel / Grafana | OTLP endpoint; dashboards for §15.4 metrics |

**OpenBao authentication.** The Transit signer (`[signer] kind = "transit"`) and the KV secret store (`[secrets] kind = "openbao"`) share one OpenBao client per address and auth method, so they log in and renew once. Each section sets exactly one of:

- `kubernetes = { mount, role, jwtFile }` — preferred. The server logs in at `v1/auth/<mount>/login` with `{role, jwt}`, where `jwt` is a projected ServiceAccount token (audience `https://bao.home.shdr.ch` on aether) re-read at every login. It logs in at start, renews the client token (`auth/token/renew-self`) at ~2/3 of its lease, and logs in again when renewal fails or the lease reaches its max TTL. No standing credential lives in the cluster. On aether: backend `kubernetes-aether`, role `aether-k8s-daimyo-server` (SA `daimyo-server` in `daimyo-system`, policy `daimyo-server`, token TTL 1h, max 4h).
- `tokenFile` — a token read from the file on every request, so a rotated file takes effect without a restart. A periodic token is renewed at ~half its TTL (`auth/token/lookup-self`, then `renew-self`). Mint it as an orphan: a child token dies with its parent.

The chart selects the mode with `openbao.auth` (`kubernetes` by default once `openbao.kubernetesAuth.role` is set, else `token`) and mounts the credential directly at `/var/run/secrets/openbao/token`: a projected ServiceAccount token volume, or the `openbao.token` Secret. The `render-config` init container never copies it. OpenBao error responses surface as `openbao returned <status>: <errors>` (for example `openbao returned 403: permission denied`) in logs and failure messages.

### 18.4 High availability and upgrades

- Two `daimyo-server` replicas; API traffic on both; singleton loops gated by PostgreSQL advisory locks (D17); tasks survive replica loss via leases (§8.5).
- A lock holder checks every second that its session still holds the lock; when the session dies (a PostgreSQL restart or failover), the loop stops and competes for the lock again, so two replicas never run one singleton loop side by side.
- `/readyz` depends only on PostgreSQL, checked within 500 ms (readiness probe timeout 2 s). NATS state comes from a background probe every 5 s and is reported in the body and as `daimyo_nats_up`; a NATS outage never makes a replica NotReady.
- PostgreSQL via CNPG with continuous backup to S3; NATS JetStream with 3 replicas per stream.
- Rolling upgrades: migrations run before the new version serves; the previous version must tolerate the new schema (expand-then-contract migrations).
- CRD API `v1alpha1` in v1; conversion webhooks are introduced only when `v1beta1` exists.
- Daimyo supports contract versions N and N−1.

## 19. Repository layout

Cargo workspace plus SDKs, in repository `daimyo`:

```
daimyo/
  Cargo.toml
  crates/
    daimyo-types/        shared domain types, IDs, CRD structs (kube derive)
    daimyo-store/        sqlx queries, migrations, RLS session setup
    daimyo-identity/     inbound JWT validation, task-token issuer, JWKS, discovery
    daimyo-authz/        Cedar entities, baseline policies, evaluation
    daimyo-expr/         CEL evaluation helpers
    daimyo-config/       CRD controller, revision compiler, endpoint resolution
    daimyo-engine/       task state machine, admission, leases, adoption, timers, outbox
    daimyo-workflow/     workflow and approval engine
    daimyo-launcher/     backend trait, KataPodBackend
    daimyo-broker/       grants: LiteLLM, GitLab, OpenBao, Secret delivery, revocation
    daimyo-sandbox/      sandbox service over pods/exec
    daimyo-events/       CloudEvents, JetStream publisher and consumers, SSE
    daimyo-a2a/          A2A 0.3.0 types, client, server facade
    daimyo-api/          axum routes: REST, SSE, A2A, MCP, webhooks
    daimyo-archive/      task archive and audit export
  bins/
    daimyo-server/       composes api, engine, controller roles
    daimyo-sidecar/      localhost credential proxy
    daimyoctl/           CLI, including conformance
  sdk/
    python/daimyo-agent-sdk/
    typescript/daimyo-agent-sdk/
  deploy/helm/daimyo/
  examples/echo-agent/      Python reference agent
  docs/
```

Crate choices: `tokio`, `axum`, `hyper`, `sqlx` (PostgreSQL, compile-time checked queries), `kube` + `kube-runtime`, `async-nats`, `cedar-policy`, `cel-interpreter`, `jsonschema`, `jsonwebtoken`, `rmcp` (MCP), `opentelemetry` + `tracing`, `serde`, `ulid`.

## 20. Testing strategy

| Layer | What |
|---|---|
| Unit | Property-based tests (`proptest`) for the task and workflow state machines: only legal transitions; every terminal state schedules revocation and deletion; replay of any prefix of committed transitions reaches the same state. CEL and Cedar policy tests. Schema validation tests. |
| Integration | Real PostgreSQL (testcontainers) and an embedded NATS server with a `FakeBackend` launcher running the echo agent in-process: admission, idempotency, quotas, budgets, streaming, outbox, triggers, workflows, approvals. |
| Recovery | Kill the engine mid-task (adoption and resubscribe); delete the agent pod (`lost`); deadline (`timed_out`); restart during outbox publication (no duplicate events); duplicate trigger delivery (one task). |
| Contract | `daimyoctl conformance` against the Python and TypeScript echo agents in CI. |
| End-to-end | kind cluster in CI with the RuntimeClass mapped to runc; full Marrow-shaped task and a sandbox exec. |
| Staging | aether staging with real Kata: a Marrow task, a Siege task with a `browser` sandbox, the `staging-attack` workflow with an approval. |
| Security | Cross-org reads fail at Cedar and at RLS independently; agent container environment and filesystem contain no granted secret; tokens with a wrong `aud` or untrusted `iss` are rejected; sidecar rejects paths outside a grant. |

## 21. Milestones and acceptance

| Milestone | Delivers | Acceptance |
|---|---|---|
| **M1 — Task spine** | store, identity (inbound + task tokens), authz baseline, config controller with `Org`/`Project`/`Agent`, KataPodBackend, sidecar with `model` grant, REST tasks + SSE, outbox + JetStream, echo agent, Python SDK | `daimyoctl run seven30/marrow/echo.say` completes on aether in a Kata pod; the agent container holds no secret; killing `daimyo-server` mid-task ends in `succeeded` after adoption |
| **M2 — Broker and archive** | `git` and `http` grants, revocation sweep, ledger and budgets, quotas, task archive, audit chain, metrics and traces | Marrow `shape` opens an MR in `plan-artifacts` through the git grant; spend is recorded; a budget overrun is rejected at admission |
| **M3 — Sandboxes and Siege** | sandbox service, `shell` and `browser` classes, task-owned sandboxes, `calls` delegation | Siege `attack` creates a `browser` sandbox, runs a Playwright reproduction against a staging URL, and returns schema-valid findings |
| **M4 — Workflows and triggers** | workflow engine with all step types, approvals, timers, event waits, webhooks, trigger consumer | `staging-attack` tasks end to end from a CI webhook, including human triage and issue filing; crash-resume tests pass |
| **M5 — Interfaces and quality** | A2A facade, MCP, full `daimyoctl`, conformance attestations, TypeScript SDK, canary endpoints, offline evaluation workflow | Marrow is invoked over A2A and MCP; an evaluation workflow compares two Marrow config bundle versions by score |
| **M6 — Sessions** | Session model and lifecycle (§11a), sidecar snapshot/restore, contract `session` field and SDK hooks, REST/A2A/MCP/`daimyoctl chat` surfaces, session quotas and Cedar actions | From a phone, Open WebUI (over MCP, via Tailscale → LAN Caddy) holds a three-turn conversation with a session-enabled agent; after the idle TTL the session is `cold` with no pod; the next message resumes with `/workspace` contents and the last checkpoint intact. The example agent is `examples/notes-agent` (image `notes-agent`, operation `note`); `scripts/m6-gate.py` drives the same conversation over the public MCP endpoint and `docs/ops/open-webui.md` records the Open WebUI connection, the Keycloak audience mapper and the Agent CR the phone check needs |
| **M7 — MCP grants, declarative agents, files, memory, tool policies, durable tasks** | Durable tasks (§8.7): continuous journal, resume after pod loss, replay-safe tools, session fork; generic `mcp` grants (§9.1) with tool allowlists; declarative harness agents (§6.3); outcomes (§6.4); tool permission policies with phone approvals (§9.4); `s3` grant, files, and mounts (§11c.1–2); memory stores with versions, search, and dreams (§11c.3) | On aether: an agent with an `mcp` grant for a browser MCP server opens a browser session and scrapes a page, a disallowed tool is refused, and an `ask` tool pauses until approved from the phone; a `researcher` harness agent defined only by `kubectl apply` answers over MCP from the phone in a session with an attached PDF, uses `aws s3 cp` on its home prefix, writes a memory note that a later session finds via `memory_search`, and a dream proposes a consolidated store applied after approval; a task with an outcome rubric iterates until the grader passes |
| **M8 — Script workflows and schedules** | Script workflows (§11.5) with the `workflow-runner` agent, deterministic call keys, save/rerun, `workflows watch`; schedules (§12.6) on agents and workflows | On aether: an agent submits a script over MCP that fans out 20 echo tasks in two phases with an adversarial-review phase, the runner VM is killed mid-task and the workflow completes without re-running finished calls; the script is saved and rerun with new input; a `*/5 * * * *` schedule fires on time across a server restart with no duplicate task |

**v1 is done** when M1–M8 acceptance passes on aether and Marrow and Siege run in production on Daimyo.

## 22. Risks and verification items

| Item | Verify in | Fallback |
|---|---|---|
| Native sidecars (`initContainers` with `restartPolicy: Always`) behave correctly under Kata | M1 | Regular second container with a readiness gate on the sidecar |
| Kata pods in `sandbox`-tier namespaces reach LiteLLM, GitLab, and staging hosts through the tier's declared endpoints | M1 | Adjust the tier declarations for `<org>-tasks` |
| Container escape inside a Kata VM exposes the sidecar's grants | accepted for v1 | v2 Substrate backend injects credentials outside the guest |
| A2A 0.3.0 support in the Strands/`a2a-sdk` versions we pin | M1 | The Python SDK implements the 0.3.0 JSON-RPC surface directly |
| `pods/exec` stdin streaming for archive upload at multi-hundred-MB sizes | M3 | Upload through an object-store presigned URL fetched inside the sandbox |
| LiteLLM key spend reporting latency at task end | M2 | Reconcile spend in the 5-minute sweep and mark ledger rows provisional |
| vcluster callers reaching `daimyo.home.shdr.ch` via the SNI allowlist | M1 | vcluster host-service replication |
| Any process in the pod listening on loopback is reachable by the subject's browser | accepted for v1 | Intended for non-reserved ports; reserved sidecar and harness ports are unconditionally refused by the client |

## 23. Later versions

| Version | Scope |
|---|---|
| v1.1 | OpenBao JWT auth and other external federation on task tokens; Claude Code adapters in the TypeScript SDK. The RFC 8693 token-exchange endpoint first planned here is built (§7.6) |
| v2 — product tier | Per-customer scoping; interactive streaming to product frontends (AG-UI); product event bridge from product NATS via leafnodes; delegated OAuth with a consent flow; Slack approval interface; web console; session snapshots of process memory (resume without replay) |
| v2 — runtime | Substrate backend (gVisor and microVM classes, snapshots, egress gateway with credential injection, egress allowlists); Colony sandbox engine on the Sandbox API |
| v2 — quality | Online evaluation of live tasks, statistically tested A/B experiments, prompt and tool-description recommendations from archived traces |
| Open source | License, public repository, generic defaults for every pluggable interface (issuer, secrets, model gateway, git provider, object store, runtime backend) |

## 24. References

- `marrow/docs/research/0001-lightweight-kata-sandboxes.md`
- `marrow/docs/research/0002-open-source-agent-control-planes.md`
- `meta/docs/studio/overview.md` (product shape, automation with a human in the loop)
- A2A protocol 0.3.0: https://a2a-protocol.org/v0.3.0/specification/
- CloudEvents 1.0: https://github.com/cloudevents/spec
- RFC 8693 (token exchange, `act` claim), RFC 9457 (problem details)
- Cedar: https://www.cedarpolicy.com/ · CEL: https://cel.dev/
- kagent v1 architecture (design reference): https://github.com/kagent-dev/kagent/tree/main/docs/architecture
- AWS Bedrock AgentCore developer guide (feature reference): https://docs.aws.amazon.com/bedrock-agentcore/latest/devguide/
