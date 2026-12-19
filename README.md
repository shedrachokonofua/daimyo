# Daimyo

Daimyo is a self-hosted, multi-tenant control plane for AI agents on Kubernetes. Run agents in Kata microVMs or WebAssembly sandboxes and control them over REST, MCP, or A2A.

> Early release (`0.1`, API group `daimyo.shdr.ch/v1alpha1`). Schemas and APIs may change.

## At a glance

- **Decoupled runtimes and sandboxes.** Separate the agent loop from heavy compute: run agents in lightweight [Molecule](https://github.com/shedrachokonofua/molecule) Wasm sandboxes or dedicated Kata pods, and attach on-demand, TTL-reaped Kata `SandboxClass` microVMs only when tools need native Linux. Sidecars and host proxies keep upstream credentials out of guest code.
- **Tasks and persistent agents.** One-shot tasks or resumable agents with live steering, durable alarms, and delegated sub-agent calls.
- **Topology-agnostic swarms.** Peer rooms, coordinators, or workflow-driven boards with shared budgets, leases, and task dependencies.
- **Durable workflows.** Compose agents, TypeScript/Python scripts, approvals, signals, and long-running state machines with crash recovery.
- **Self-maintaining memory and hybrid SQL recall.** Versioned, namespace-isolated Markdown stores maintained by built-in observer, dreamer, and checker loops with atomic rollback (`:revert`), paired with cross-agent read-only SQL + `pgvector`/pluggable semantic recall that scrubs secrets and XML-fences untrusted tool outputs.
- **Multi-tenant.** Per-org namespaces, PostgreSQL row-level security, Cedar policies, and hash-chained audit logs.

## Quick example

Save this `Agent` in the org’s configuration namespace. Enable the Molecule pool, substitute model aliases served by your gateway, and configure the Git and MCP grants for your environment.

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
      model: { models: [anthropic/claude-sonnet-5-5, openai/gpt-5-mini], budgetUsd: 2.0 }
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
    maxLifetime: 1d
  endpoints:
    stable: { revision: latest }
```

After the revision is ready, use `daimyoctl` to run a task or open a session.

```bash
echo '{"prompt":"Check PR #42"}' > input.json
daimyoctl run acme/backend/reviewer.review -f input.json --follow
daimyoctl chat acme/backend/reviewer.review --key pr:42
```

### Deployment requirements

- Kubernetes with Kata for pod workloads, PostgreSQL 17 with `pg_trgm` and `pgvector`, NATS JetStream, and S3-compatible storage.
- An OIDC provider for user sign-in and a LiteLLM gateway for model grants. OpenBao is optional.
- Operate through `daimyoctl`, REST, or MCP. For a single local agent, consider the standalone Molecule CLI.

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
    ENG["engine role<br/>tasks, sessions, swarms, boards,<br/>workflows, signals, alarms, approvals, recall"]
    CTL["controller + outbox<br/>CRDs → immutable revisions, JetStream publisher"]
    PG[("PostgreSQL 17<br/>(RLS per org, pg_trgm, pgvector)")]
    NATS[("NATS JetStream<br/>(per-org subjects)")]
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

- **Server** — combine `api`, `engine`, `controller`, and `outbox` roles in one binary or deploy them separately. Singleton loops use PostgreSQL advisory locks.
- **Configuration** — the controller compiles agents and their dependencies into immutable, content-hashed revisions.
- **PostgreSQL** — stores runs, sessions, boards, signals, approvals, budgets, recall indexes, and audit records. Tenant tables use row-level security.
- **JetStream** — carries CloudEvents on per-org subjects including `ext`, `tasks`, `swarms`, and `workflows` for triggers, event waits, and SSE.
- **S3** — stores session snapshots, zstd archives, artifacts, bundle versions, and org files.

## Runtimes and resources

### Execution runtimes

| Runtime | Isolation | Best for |
| --- | --- | --- |
| **`molecule`** | Fresh Wasmtime instance per run/command on shared `daimyo-molecule` pool (no guest sockets) | Triage, research, MCP orchestration, swarm specialists |
| **`claude-code`**, **`omp`**, **`strands`** | Dedicated Kata microVM pod (harness + `daimyo-sidecar`) | Native toolchains, builds, browser automation, full Linux userland |
| **Custom image** | Dedicated Kata microVM pod speaking A2A `0.3.0` on `:8080` | Digest-pinned agent images. Check the contract with `daimyoctl conformance` |
| **`SandboxClass`** | Dedicated Kata microVM pod with automatic TTL reaping | On-demand dev/exec sandboxes (`create`, streaming `exec`, tar `cp`) |

**Molecule capabilities**

- Use `harness.model` and `harness.fallbackModels` with a `model` grant. The host also supports `git`, `http`, `mcp`, and prefix-scoped `s3` grants. S3 uses a virtual `AWS_ENDPOINT_URL` and host-side SigV4 signing.
- Tools include multimodal `read_file`, the bundled `everystate.wasm` TLA+ checker, and built-in Daimyo MCP tools. Private agents can request allowed sandboxes.
- Steer a running turn. Enable `durability.onLost: resume` for S3 checkpoints and an MCP replay guard.
- Compilation rejects `kubernetes` and `tunnel` grants, writable `mounts`, built-in web tools, and `harness.image` (`HarnessUnsupported`).

### Custom resources (`daimyo.shdr.ch/v1alpha1`)

Generate CRDs with `daimyo-server crds` or use the [Helm CRDs](deploy/helm/daimyo/crds/). See [example manifests](deploy/examples/). REST, MCP, and `daimyoctl` expose different subsets of configuration operations.

| Kind | Purpose |
| --- | --- |
| `Org` | Tenant namespaces, OIDC issuers, quotas, monthly budget, S3 bucket, OpenBao path, Git identity, LLM team, external-agent allowlist. |
| `Project` | Logical grouping and default scoping inside an org. |
| `Agent` | Runtime/image, JSON Schema operations, `trust` boundary, grants, tool policies, sessions, memory mounts, triggers, endpoints. |
| `ConfigBundle` | Versioned prompts, skills (`SKILL.md`), and config files (inline or S3) pinned into revisions. |
| `SandboxClass` | Image digest, repository, or `imageRepository` prefix, CPU/memory/workspace limits, default/max TTLs. |
| `Workflow` | Step graphs or scripts, input schema, signal schemas, grants, triggers, and schedules. |
| `Schedule` | 5-field cron (IANA timezone, DST-safe slots, overlap policy) launching tasks or workflows. |
| `Policy` | Org-scoped Cedar authorization policies layered over [`baseline.cedar`](crates/daimyo-authz/baseline.cedar). |

## Execution primitives

### Tasks, sessions, and delegation

- **Tasks** support idempotency keys, JSON Schema I/O, deadlines, cancellation, quotas, `costUsd` accounting, and a crash recovery journal.
- **Sessions** keep multi-turn state by ID or by `(org, project, agent, owner, key)`. Steer a running turn, fork, rewind, upgrade, hibernate to S3, or set a durable alarm.
- **Agents as tools** — list operations such as `writer.revise` in `spec.calls`. The caller gets a tool with the callee’s input schema. Each invocation starts a child task, subject to per-turn call and concurrency limits.
- **Background jobs** — enable `spec.sessions.backgroundJobs` on a supported harness. Eligible agent tools accept `background: true` and deliver results in a later turn. List delegated calls and native sub-agent jobs with `GET /v1/sessions/{id}/jobs`. Read retained output at `GET /v1/sessions/{id}/jobs/{job_id}/output`.

### Revisions and evaluation

- **Endpoints** — route `stable` or `canary` to `latest` or a pinned revision such as `r-3`. Weighted canaries split new traffic. Tasks pin an immutable revision at admission.
- **Session upgrades** — `daimyoctl sessions upgrade "$SESSION_ID"` resolves `stable` for the next turn. A running turn finishes on its current revision.
- **Attestations** — `daimyoctl attestations revoke "$ATTESTATION_ID" --reason "Contract changed"` removes a passing attestation. A gated revision needs another valid attestation for that digest and contract to stay ready.
- **Outcome loops** — add `--rubric rubric.md --grader grader.grade --max-iterations 3` to `daimyoctl run`. A grader scores the result and gives feedback for retries. The limit is 1–10 attempts, default 3. Omit `--grader` for the org grader.
- **Datasets** — list with `GET /v1/orgs/{org}/datasets`. Upload or read JSON Lines with `PUT` or `GET` on `/v1/orgs/{org}/datasets/{name}`.
- **Offline evaluation** — `daimyoctl eval compare "$RUN_ID"` fetches a recorded evaluation run from the API and computes mean scores locally by revision fingerprint, without rerunning agents.

### Topology-agnostic swarms

- **Choose the topology.** Use a peer room, route work through a coordinator, or drive a shared board from a workflow. For sub-swarms, coordinate multiple `swarm` steps in one workflow.
- **Set limits.** Set a shared budget with per-turn reservations, a TTL, and a concurrency cap for each project-scoped swarm. Follow events over SSE or close with `POST /v1/swarms/{id}:close`.
- **Messages** address members by alias. The server records `authorKind` as `user`, `service`, `member`, or `engine` and enforces a hop limit.
- **Boards** store versioned items in `board_items` (`swarm_items` remains a compatibility view). Members claim work, update by version, and link blockers in a DAG. Unblocking can wake the assignee.
- **Leases** renew during active turns. Turn-end settlement and the lease sweeper retry eligible work up to `maxAttempts`.

### Durable script workflows

- Choose `spec.script` instead of `spec.steps`. Write TypeScript (default) or Python, with inline source or a ConfigMap reference.
- The runner records `agent`, `approval`, `waitEvent`, and `sleep` calls by phase and position or explicit key. After a crash, the script replays, reuses completed outputs, and reattaches to pending calls. Keep call order deterministic.
- Run an ad hoc script with `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:run` (`source`, optional `language`, `name`, and `input`).
- Save it as a named workflow with `POST /v1/orgs/{org}/projects/{project}/workflow-scripts:save` (`workflowRunId` and `name`).

### Workflow steps

- **Execute** an `agent`, a `swarm`, or a child `workflow`. Use `call` for HTTP or MCP through a declared grant without a model turn.
- **Control flow** with CEL `condition`, `parallel`, `map`, `loop`, `timer`, `waitEvent`, and `approval`.
- **Request work** with `board.request`. Supply `input`, set `assignee` to wake a member, or omit it for an open pool item. The engine checks `resultSchema` on completion and preserves the first terminal outcome (`done`, `failed` with a reason, or `canceled`).
- **Read or cancel** with `board.collect` for a snapshot, `board.await` for completion, or `board.cancel`. The default `try` cancels immediately. For active work, `wait` records `cancel_requested`, releases the lease, and waits for acknowledgment, turn end, or a racing `done`.
- **Defer a wait** with `approval.wait: false` or `workflow.wait: false`. The step returns `approvalId` or `runId`. Board requests use `onRunClose` and children use `onParentClose` to choose `abandon` (default) or `cancel`.
- **Race sources** with `await.any`. The first ready source in declaration order wins. Combine `signal`, `approval`, `board` (`item` or `items`), `workflow` (`run` or `runs`), `after` durations, and `until` timestamps. Lists of items, runs, or approvals support `mode: any` or `all` (default).
- **Wait for approvals** with `approval: input.id` or `approval: {id: input.id}` for a single decision. Use `approval: {ids: run.openHandles.approvals, mode: any}` for the first settled approvals and the remaining `pendingIds`.

### Durable signals

- Send `name` and `input` to `POST /v1/workflow-runs/{id}/signals`. To reach the active run for a trigger key, add `workflow` and `key` and use `POST /v1/workflow-runs/signals`.
- Declare optional payload schemas in `spec.signals`. Invalid direct submissions return HTTP 400. Invalid trigger payloads and signals that fail per-message selection go to dead letters.
- Select `one`, `all`, or `latest`. Use CEL `filter` to match messages, `orderBy` to rank them, and `supersedeThrough` to retire matches at or below a cutoff.
- Keyed event triggers support `onOverlap: skip`, `defer`, or `signal` (requires `signalName`). Triggers also support cooldowns and batching. HMAC webhooks can publish external events.
- HTTP and `workflow.signal` require Cedar `workflow::signal`. User and service owners can signal their own runs. Org policies can authorize other senders without granting cancellation.
- Within a workflow, signal or cancel another run by ID or by `workflow` and `key` in the same org and project. Waiting on or canceling a run also requires the same principal.

### Machines and continuation

- **Start** with a state name or CEL expression in `initial`. The machine inherits workflow input unless `input` overrides it.
- **Visit** a state’s `enter` graph, then take the first matching transition. Omit `with` to keep `state.input`.
- **Bound** nonterminal transitions with `maxTransitions`. At the limit, a terminal target still runs. Other targets divert to a terminal `onLimit` state or fail with `max_transitions`.
- **Recover from entry failures** with an ordered state-level `onFailure` list. Guards and `with` can read completed steps and `error` (`code`, `message`, `path`, `state`, `transitions`). An unmatched error reaches the machine step’s own `onFailure` handler.
- **Finish** with `return`, or use `continue` in a top-level machine to start a successor. The prior run records `continued` and `successorRunId`. Up to 100 handoffs carry the trigger key and pending signals forward without extending the deadline.
- **Choose a revision.** The default `version: latest` tries the active definition and falls back to the pinned one. Use `pin` to skip the upgrade. A rejected handoff raises `continuation_rejected`.
- **Track ownership** with `run.id` and `run.openHandles`. The successor takes over open `children`, `boardItems`, and `approvals`, each tagged with `policy`. `await.any` workflow sources, `workflow.signal`, and `workflow.cancel` follow successor IDs.

### Example — editorial review

This is the `spec` of a Workflow. Start with an existing `swarmId`, `start: review`, and a `payload` containing the draft’s string `id`, integer `revision`, and RFC 3339 `reviewBy` timestamp.

- The swarm needs an `editor` member. A `writer.revise` operation must accept a draft and feedback and return an updated draft.
- A newer `draft.revised` signal cancels the old request. A request for changes sends the draft to the writer. Other board outcomes and the review deadline return the review or timer result.
- A handoff saves the intended next state and its payload, including any outstanding item ID.

```yaml
project: backend
timeout: 1d
input:
  schema:
    type: object
    required: [swarmId, start, payload]
    properties:
      swarmId: { type: string }
      start: { enum: [review, waiting, replace, revise] }
      payload: { type: object }
signals:
  draft.revised:
    schema:
      type: object
      required: [draft]
      properties:
        draft:
          type: object
          required: [id, revision, reviewBy]
          properties:
            id: { type: string }
            revision: { type: integer }
            reviewBy: { type: string }
steps:
  - id: editorial
    machine:
      initial: input.start
      input: input.payload
      maxTransitions: 24
      onLimit: handoff
      states:
        review:
          enter:
            - id: request
              board:
                swarm: input.swarmId
                request:
                  title: Review draft
                  assignee: editor
                  input: state.input
                  onRunClose: cancel
                  resultSchema:
                    type: object
                    required: [decision, feedback]
                    properties:
                      decision: { type: string, enum: [approved, changes_requested, unable_to_review] }
                      feedback: { type: string, minLength: 1 }
          transitions:
            - to: waiting
              with: '{"draft": state.input, "itemId": steps.request.output.id}'
        waiting:
          enter:
            - id: next
              await:
                any:
                  - signal:
                      name: draft.revised
                      mode: latest
                      filter: signal.input.draft.id == state.input.draft.id
                      orderBy: signal.input.draft.revision
                      supersedeThrough: state.input.draft.revision
                  - board: { swarm: input.swarmId, item: state.input.itemId }
                  - until: state.input.draft.reviewBy
          transitions:
            - when: 'steps.next.output.kind == "signal"'
              to: replace
              with: '{"draft": steps.next.output.input.draft, "old": state.input.itemId}'
            - when: >-
                steps.next.output.kind == "board" &&
                steps.next.output.outcome == "done" &&
                steps.next.output.result.decision == "changes_requested"
              to: revise
              with: '{"draft": state.input.draft, "feedback": steps.next.output.result.feedback}'
            - to: done
              with: '{"draft": state.input.draft, "review": steps.next.output}'
        replace:
          enter:
            - id: cancelOld
              board:
                swarm: input.swarmId
                cancel: { item: state.input.old, mode: try }
          transitions:
            - to: review
              with: state.input.draft
        revise:
          enter:
            - id: rewrite
              agent: { agent: writer, operation: revise, input: state.input }
          transitions:
            - to: review
              with: steps.rewrite.output
        handoff:
          continue:
            version: latest
            input: '{"swarmId": input.swarmId, "start": machine.nextState, "payload": state.input}'
        done:
          return: state.input
```

## Memory and recall

- **Stores** mount versioned Markdown at `/memory/<store>` with `read` or `write` access. Use `memory_patch` with `expectedVersion` for optimistic updates or restore a prior version.
- **Upkeep** runs built-in observer, dreamer, and checker loops per store—observing quiet conversations, consolidating notes nightly in the store’s timezone, and recording written versions for atomic rollback via `POST /v1/memory-dreams/{dream}:revert`. Customize them with `upkeep.instructions`.
- **Recall** indexes finished turns from memory-enabled workloads. Tool summaries undergo secret scrubbing. Recalled tool output is marked as untrusted. Agents can recall conversations for the same owner across agents sharing a store.
- **Search** with `recall_list`, `recall_read`, and `recall_search`. The pluggable `SearchBackend` defaults to PostgreSQL full-text and vector search. Set `DAIMYO_SEARCH_BACKEND=delphi` and configure Delphi for external indexing and retrieval.
- **Forget** selected passages of your own conversations with `POST /v1/recall:forget`. This excludes them from recall and preserves the source conversations.
- **Query** with `recall_query` for validated read-only SQL, including joins, window functions, full-text snippets, and semantic scoring.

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

## Files, tools, and workspaces

- **Org files** use prefix-scoped S3 storage and presigned transfers. Stage task and turn inputs under `/workspace/inputs` by `key`, `prefix`, or `fileSet` with an optional `subset`.
- **File sets** (`file_sets`) pin immutable selections of verified uploads from org files or task artifacts. Create or list them with `POST` or `GET` on `/v1/orgs/{org}/file-sets`. Consumers reference staged files without receiving S3 credentials.
- **MCP file rules** (`mcp.files`) let tools reference workspace paths with `{"$file":"path"}` for uploads and `"$out":"path"` for downloads. The sidecar moves bytes through a named HTTP grant and supplies the credential.
- **Task artifacts** support `PUT` and `GET` on `/v1/tasks/{id}/artifacts/{name}`. Upload before the task ends.
- **Session workspaces** expose `GET /v1/sessions/{id}/files`, file reads and writes at `/v1/sessions/{id}/files/{*path}`, and tar downloads at `GET /v1/sessions/{id}/archive`. Read responses identify the live workspace or journal.
- **Sandboxes** support `GET` and `PUT` for both `/v1/sandboxes/{id}/files/{*path}` and `/v1/sandboxes/{id}/archive`. Agents with sandbox access can also use `sandbox_read_file` and `sandbox_write_file`.

## Security model

### Credential isolation

- **Kata** — `daimyo-sidecar` checks grants and tool policies on loopback, adds upstream credentials, and forwards requests.
- **Molecule** — the Wasmtime host enforces grants and policies. The guest has no direct network sockets.

<details>
<summary><strong>Sidecar loopback ports</strong></summary>

| Loopback port | Grant / role |
| --- | --- |
| `127.0.0.1:15000` | Readiness (`/readyz`), input delivery, durable journal position. |
| `127.0.0.1:15001` | **Model proxy** (`model`) — virtual keys, per-task & per-swarm USD budgets. |
| `127.0.0.1:15002` | **Git proxy** (`git`) — repo allowlist, read/write separation, bot tokens. |
| `127.0.0.1:15003` | **Daimyo API proxy** — ES256 workload JWT injection (delegation, artifacts, sandboxes, swarms, alarms). |
| `127.0.0.1:15004` | **HTTP proxy** (`http`) — OpenBao secret headers, OAuth2 client credentials, audience-scoped task tokens. |
| `127.0.0.1:15006` | **MCP proxy** (`mcp` + built-in `daimyo`) — `tools/list` filtering, glob allowlists, `allow`/`ask`/`deny` approval gates. |
| `127.0.0.1:15007` | **S3 proxy** (`s3`) — prefix-scoped bucket access with placeholder guest creds. |
| `127.0.0.1:15008` | **Tool-decision hook** — harness built-in tool policy evaluation. |
| `127.0.0.1:15009` | **Kubernetes API proxy** (`kubernetes`) — Secret-bound ServiceAccount forwarding. |

A `tunnel` grant can restrict allowed ports. Ports `0`, `8080`, and `15000`–`15009` are always reserved.

</details>

### Trust, identity, and audit

- **External agents** (`trust: external`) can use model grants and HTTP/MCP hosts in `Org.spec.externalAgents.allowedHosts`. They cannot mount memory, delegate, request sandboxes, or set self-alarms. External swarm replies go to `replyTo`, defaulting to the owner.
- **Identity** — callers use org OIDC issuers. Daimyo signs ES256 workload tokens with PEM keys or OpenBao Transit.
- **Discovery and exchange** — `GET /orgs/{org}/.well-known/openid-configuration`, `GET /orgs/{org}/jwks.json`, and RFC 8693 `POST /orgs/{org}/token`.
- **Authorization** — Cedar evaluates org policies alongside the [baseline](crates/daimyo-authz/baseline.cedar) against the [schema](crates/daimyo-authz/schema.cedarschema). Org permits cannot override baseline forbids.
- **Audit** — per-org hash chains export daily to S3. Verify with `daimyoctl audit verify`.

## Protocols

- **REST and SSE** — `GET /v1/openapi.json` serves OpenAPI 3.1. Errors use RFC 9457 `application/problem+json`. Resume CloudEvents streams with `Last-Event-ID`.
- **A2A 0.3.0** — fetch the Agent Card at `GET /a2a/{org}/{project}/{agent}/.well-known/agent-card.json` and send JSON-RPC to `POST /a2a/{org}/{project}/{agent}`.
- **MCP 2026-07-28** — stateless Streamable HTTP at `POST /mcp`, with RFC 9728 metadata at `GET /.well-known/oauth-protected-resource`.
  - Control-plane tools use Cedar authorization. Workloads get built-in tools according to their grants, including `memory_search`, `recall_*`, `swarm_*`, `session_alarm_*`, and `upload_artifact`.
  - SSE carries `notifications/progress` for `sandbox_exec` and blocking `session_send`. Disconnects propagate cancellation.
  - Tasks (SEP-2663) persist handles in PostgreSQL and accept approval responses through `tasks/update`.
  - Events (SEP-3415) support polling, SSE, and HMAC-signed Standard Webhooks for `task.events`, `session.events`, `workflow.events`, and `approval.events`.

## Getting started

### Operate with `daimyoctl`

Use the reviewer input above. Substitute your agents, sandbox class, and memory store. For conformance, set `AGENT_IMAGE` to a digest-pinned image and supply its own `agent.yaml`. The shell examples use `jq`.

```bash
# Configure and sign in (OIDC device flow)
export DAIMYO_SERVER=https://daimyo.example.com DAIMYO_ORG=acme
daimyoctl login --issuer https://sso.example.com/realms/acme

# Tasks, keyed sessions, and durable alarms
daimyoctl run acme/backend/reviewer.review -f input.json --follow
daimyoctl chat acme/backend/reviewer.review --key pr:42
SESSION_ID=$(daimyoctl sessions ls --agent reviewer --state open --key pr:42 -o json | jq -er '.items[0].id')
daimyoctl sessions alarms set "$SESSION_ID" --delay-seconds 900 --message "Recheck CI status"

# Swarms and board items
SWARM=$(daimyoctl swarms create --project backend --key incident:42 \
  --budget-usd 5 --ttl 2h \
  --member logs.chat:logs --member verifier.chat:verifier:warm -o json | jq -r .id)
daimyoctl swarms post "$SWARM" --to logs --body "Investigate elevated 5xx on checkout"
daimyoctl swarms items "$SWARM"
daimyoctl swarms events "$SWARM"  # add --follow to stream
daimyoctl swarms close "$SWARM"

# Ephemeral sandboxes
SB=$(daimyoctl sandbox create --class shell --ttl 2h -o json | jq -r .id)
daimyoctl sandbox exec "$SB" -- bash -c 'uname -a && pwd'
daimyoctl sandbox rm "$SB"

# Approvals, memory, audit, and conformance
daimyoctl approvals ls
daimyoctl memory ls engineering
daimyoctl memory dream engineering
daimyoctl audit verify
daimyoctl conformance "$AGENT_IMAGE" --agent agent.yaml --attest
```

### Develop locally

Requires Rust (`rust-toolchain.toml`, edition 2024, MSRV 1.97), Docker or Colima, and [`go-task`](https://taskfile.dev) (or `nix develop`).

```bash
git clone https://github.com/shedrachokonofua/daimyo && cd daimyo
bash scripts/prepare-molecule.sh    # fetch pinned source (override with MOLECULE_GIT_URL)
task dev:up                         # PostgreSQL 17, NATS JetStream, S3 (deploy/dev/compose.yaml)
task build                          # build from committed .sqlx offline cache
task fmt && task lint && task test  # rustfmt, clippy -D warnings, tests
task sqlx:prepare                   # regenerate .sqlx cache after SQL/migration changes
```

Run all four roles with a configured server binary.

```bash
daimyo-server --config /etc/daimyo/daimyo.toml serve --roles api,engine,controller,outbox --migrate
```

### Deploy to Kubernetes

Use the [Helm chart](deploy/helm/daimyo).

1. Install the [chart CRDs](deploy/helm/daimyo/crds/) or generate them with `daimyo-server crds`.
2. Configure values for PostgreSQL (CNPG, StatefulSet, or external), NATS JetStream, S3, signer (OpenBao or PEM), LLM gateway, and pinned harness/sidecar image digests.
3. To enable the Wasm pool, set `molecule.enabled: true` and `molecule.agentComponent` ([`docs/ops/molecule-runners.md`](docs/ops/molecule-runners.md)).
4. Label watched resources with `daimyo.shdr.ch/instance: <config.controller.instance>`.

## Repository layout

<details>
<summary><strong>Binaries, crates, harnesses, and SDKs</strong></summary>

| Path | Responsibility |
| --- | --- |
| `bins/daimyo-server` | Control-plane binary (`api`, `engine`, `controller`, `outbox` roles + `crds` generator). |
| `bins/daimyo-sidecar` | In-pod zero-credential loopback proxy (`15000`–`15009`), built-in MCP server, tool policy gate, durable journal. |
| `bins/daimyo-molecule` | Wasmtime runner host for `kind: molecule` agents. |
| `bins/daimyoctl` | CLI, evaluation comparisons, and conformance attestations. |
| `crates/daimyo-types` | Shared IDs, CRDs, contract v1, swarm/board/session/alarm models, CloudEvents, RFC 9457 `Problem`. |
| `crates/daimyo-store` | PostgreSQL 17 persistence (`sqlx`), migrations, RLS, advisory locks, outbox, board items, workflow signals, recall, MCP subscriptions. |
| `crates/daimyo-api` | Axum REST/SSE router, OpenAPI 3.1 generator, A2A facade, MCP `2026-07-28` server. |
| `crates/daimyo-engine` | Task, session, and swarm/board state machines, admission, budgets, quotas, steering/recovery, memory upkeep, SQL recall. |
| `crates/daimyo-workflow` | Graph and script execution, machines, board operations, waits, signals, continuation, triggers, and schedules. |
| `crates/daimyo-workload` | Shared workload grant contracts, built-in MCP handlers, sidecar/molecule wire helpers. |
| `crates/daimyo-expr` | CEL compiler/evaluator (`sha256()`, `slug()`, `sanitize_markdown()`) and scopes (`input`, `steps`, `state`, `machine`, `run`, `error`, `signal`, `event`). |
| `crates/daimyo-cron` | 5-field cron scheduling in IANA timezones with DST-safe slots. |
| `crates/daimyo-launcher` | Runtime backends (Kata K8s pods + Molecule Wasm dispatch). |
| `crates/daimyo-sandbox` | `SandboxClass` lifecycle, pod manifests, exec streaming, file/tar I/O, TTL reaper. |
| `crates/daimyo-broker` | Workload grants, model keys, Git tokens, OpenBao secrets, S3 access, and Kubernetes tokens. |
| `crates/daimyo-identity` | Per-org ES256 OIDC issuer, JWKS, RFC 8693 token exchange. |
| `crates/daimyo-authz` | Cedar schema, baseline policies, and org policy evaluator. |
| `crates/daimyo-config` | Kubernetes CRD controller and immutable revision compiler. |
| `crates/daimyo-events` | NATS JetStream publisher/consumer and CloudEvents streams. |
| `crates/daimyo-archive` | S3 task archives and zstd JSONL storage. |
| `crates/daimyo-vfs` | Session workspace mount tables: versioned, fenced snapshots, materialization and incremental sync over journal state archives (#42). |
| `crates/daimyo-conformance` | Black-box agent contract checks and conformance reports. |
| `crates/daimyo-a2a` | A2A `0.3.0` JSON-RPC client/server types. |
| `crates/daimyo-supervise` | Panic-isolating loop supervisor with exponential backoff. |
| `crates/daimyo-telemetry` | Structured JSON logging and OTLP/HTTP span export. |
| `harness/` | Built-in harness images (`claude-code`, `omp`, `strands`, `workflow-runner`). |
| `sdk/` | Python (`sdk/python`) and TypeScript (`sdk/typescript`) agent SDKs. |
| `skills/` | Built-in agent skills (`daimyo-recall`). |
| `deploy/helm/daimyo` | Production Helm chart (server, pre-pull DaemonSet, optional CNPG Postgres, NATS, Molecule StatefulSet). |

</details>

## Further reading

- [Core design](docs/specs/2026-10-06-daimyo-v1-design.md) · [Workflows, machines, boards, and signals](docs/specs/2026-12-16-workflow-machines-and-swarm-boards-design.md)
- [Swarms, keyed sessions, and alarms](docs/specs/2026-12-07-swarms-and-keyed-sessions-design.md) · [Agents as tools](docs/specs/2026-10-25-agents-as-tools-design.md) · [Background agent calls](docs/specs/2026-10-30-background-agent-calls-design.md)
- [Tool files](docs/specs/2026-11-24-tool-files-design.md) · [GitLab identities and Kubernetes grants](docs/specs/2026-10-24-gitlab-identities-and-kubernetes-grant-design.md)
- [Molecule runtime](docs/specs/2026-10-25-molecule-runtime-design.md) · [Runner operations](docs/ops/molecule-runners.md) · [Open WebUI](docs/ops/open-webui.md)
- [Automatic memory](docs/specs/2026-11-23-automatic-memory-design.md) · [Memory attachments](docs/specs/2026-11-28-memory-attachments-design.md)
- [Conformance and attestations](docs/ops/conformance-kit.md) · [Upgrades and migrations](docs/ops/upgrades.md)

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).
