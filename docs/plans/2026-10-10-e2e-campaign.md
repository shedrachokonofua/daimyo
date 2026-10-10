# E2E campaign: test every built capability on aether, driven by agents

**Goal.** Exercise every capability Daimyo has today, end to end, on the real aether cluster: real Kata VMs, real LiteLLM (`moira/flash` for every model call), real Keycloak, the real Deskplane MCP server, real S3, NATS and Postgres. Record pass/fail with evidence for each check, fix every defect found, and re-run until green.

**Out of scope until built** (each gets added when its milestone lands): outcomes (§6.4), tool permission policies (§9.4), machines (§11b), files/S3 grant/memory (§11c), schedules (§12.6), script workflows (§11.5).

## Venues

| Venue | What runs there | Rules |
|---|---|---|
| **Prod org `qa`** (`org-qa` config namespace, `qa-tasks` task namespace, defined in aether `daimyo.tf`) | Realistic flows: Keycloak users and service accounts, the public URL `https://daimyo.home.shdr.ch`, real Deskplane, A2A/MCP clients, harness agents, sessions, workflows, webhooks, sandboxes, observability | Standing approval: campaign agents may `kubectl apply/delete` Daimyo CRs in `org-qa` only, each labelled `daimyo.shdr.ch/instance: daimyo` and `daimyo.shdr.ch/campaign: e2e`. Never touch `org-personal`, `org-seven30`, `daimyo-system` or other namespaces. Every agent cleans up what it creates. |
| **Disposable installs** (`scripts/e2e-aether.sh --keep`, `daimyo-e2e-<id>`) | Destructive and HA tests: replica kills, quota floods, deadline storms, a second org for isolation, NATS/Postgres restarts inside the install | Real LiteLLM via a copied key (moira/flash) instead of fake-litellm where the test needs a model. Tear down fully: namespaces, cluster Org, RBAC, deploy token; never touch shared CRDs. |

**Model:** every agent under test uses `moira/flash` (budget $1 per agent unless the test is about budgets). **Credentials:** Keycloak `daimyo-smoke` client credentials for API calls; a `qa` Keycloak user for device-flow and phone tests if needed.

## Test areas (one workstream each, run in parallel)

### A. Task lifecycle and engine (§8)
- States: admitted → starting → running → succeeded; `needs_review` via schema-invalid output; `failed` with each failure reason (§8.6: agent error, crash, schema, start, limit, deadline); `timed_out`; `canceled` from pending, admitted, starting and running; `lost` when the agent pod is deleted.
- Admission: idempotency key replay returns the same task; concurrent-task quota rejects or queues per §17; input schema rejection (400 problem).
- Liveness: kill a server replica mid-task (adoption, events stored once); sever an agent stream (reattach); deadline expiry while streaming.
- Output caps: event count/bytes and result-size caps produce `limit` failures.
- Venue: `qa` for the happy paths and schema failures; disposable for kills and quota floods.

### B. Identity, authorization, isolation (§7)
- Inbound auth: Keycloak RS256 user and service tokens; expired, wrong-audience, unknown-issuer and bad-signature tokens are rejected; `requiredClaims` scoping.
- Task identity: the task token's issuer/JWKS/discovery; delegation `act` chain on child tasks.
- Cedar: default deny for tasks; org Policies grant `agent::invoke`, `sandbox::*`, `task::read`; a user without access gets 403/404.
- Isolation: a second org in a disposable install cannot read or start the first org's tasks, agents, sessions, events or archives (REST, A2A, MCP, SSE); RLS holds when queried directly; NATS account separation; S3 bucket separation; task pods of one org can't reach another org's tasks namespace (NetworkPolicy probe from a sandbox).

### C. Grants and sidecar (§9)
- Model grant: per-task LiteLLM key with model allowlist and budget; key revoked when the task ends; spend lands in the ledger. **Known: moira subscription models cost $0 in LiteLLM; verify how budgets behave and whether any non-zero-cost path exists.** Budget exhaustion → `limit`.
- git grant: clone a GitLab repo with a scoped token; push denied where read-only.
- http grant: allowed `pathPrefixes` pass, others are refused; the credential header is injected.
- mcp grant: allowlisted tools only (others hidden from `tools/list` and refused on `tools/call`); no-auth and secret-auth variants; client credentials stripped.
- Implicit Daimyo API grant: an agent calls the Daimyo API with its task token.
- No credential ever appears in the agent container's env or files; the revocation sweep cleans orphaned grants.

### D. Harness agents (§6.3)
- claude-code, codex and omp harnesses each answer an `ask` on moira/flash.
- Tools: bash and files work inside `/workspace`; MCP tools via a grant; tools disabled when switched off.
- Operations: `promptTemplate` (CEL) and `outputSchema` (valid → result; invalid → `schema` failure); skills from a ConfigBundle; `maxTurns`.
- Revisions: a system-prompt change makes a new revision; the stable endpoint moves to it.

### E. Sessions (§11a, M6 acceptance)
- Create a session, hold a multi-turn conversation that relies on earlier turns, queue turns, steer and interrupt, and handle awaiting-input.
- Idle TTL → `cold` with no pod; the next message resumes with `/workspace` contents and the checkpoint intact; the harness resumes natively.
- Surfaces: REST + SSE, A2A `contextId`, MCP session tools, `daimyoctl chat`.
- Session quotas and Cedar actions.
- Phone path: an MCP client over the public URL (scripted as Open WebUI would call it).

### F. Workflows, approvals, triggers, webhooks (§11, §12)
- Graph workflows: agent steps, approval steps (resolve via REST, CLI and MCP; reject; expiry), timers, event waits, loops/parallel branches, CEL expressions, step failure handling, cancel.
- Triggers: NATS `ext` events start tasks and workflows (filter + input CEL); webhooks with HMAC verification (valid, invalid, replayed).
- Durability: a workflow survives a server restart mid-run (disposable).
- Events: `daimyo.task.*`, `daimyo.workflow.*`, `daimyo.approval.v1` arrive on JetStream in order; SSE resume with `after`.

### G. Sandboxes and calls (§10)
- `shell` and `browser` classes: create, exec (streamed output, exit code), file put/get, archive copy, delete; task-owned sandboxes are cleaned up when the task ends; sandbox quotas; sandbox pods run under Kata.
- `calls`: agent A calls agent B; depth and fan-out limits; the child carries the delegation chain; parent cancel propagates.

### H. Interfaces (§14)
- REST: every route in §14.1 (list, get, filters, pagination, problem errors).
- A2A facade: an external A2A client (not the SDK) sends `message/send`, `message/stream`, `tasks/get`, `tasks/cancel` and `tasks/resubscribe`, and reads the agent card.
- MCP server: an MCP client lists tools and calls `task_*`, `session_*`, `approvals_*` and agent tools over Streamable HTTP.
- `daimyoctl`: every §14.4 subcommand against prod `qa` (login via device flow is manual; the rest uses a token).

### I. Quality loop (§13.7, §15.3)
- Conformance kit against a good agent (pass + attestation posted) and a deliberately broken one (fail); the attestation gate holds an unattested revision.
- Canary endpoints: weight split observed over N tasks; promote and roll back.
- Offline eval: datasets upload, an evaluation workflow over two bundle versions, `daimyoctl eval compare`.

### J. Observability, audit, archive, events (§12, §15)
- Archive: every task writes `events.jsonl`, `input.json`, `result.json`, `task.json` to the org bucket; sessions archive their transcript.
- Audit: hash chain verifies; tampering is detected; export to S3.
- Metrics: every §15.4 metric is present and moves (tasks started/finished, active, outbox failing rows, spend); traces reach Tempo with the task's `traceparent`.
- Outbox: every subject family publishes (tasks, sessions, sandboxes, audit, workflows, approvals); the failing-rows gauge stays 0.

### K. Resilience (disposable installs only)
- Server replica kill during: a streaming task, a session turn, a workflow step, a sandbox exec, an approval resolve.
- NATS restart inside the install: the outbox backs off and drains afterwards; triggers resume.
- Postgres restart inside the install: the engine and API recover without lost tasks.
- Rolling upgrade of the server while tasks run.

## Execution

1. **Prep:** add org `qa` to aether (`daimyo.tf` + namespace contracts: `org-qa`, `qa-tasks`, pull secret, egress CNP incl. Deskplane, Org/Project CRs, Policies for calls and sandboxes); one shared `qa` test-agent catalog (echo, a harness agent per kind on moira/flash, browser-probe, caller, a schema-strict agent, a slow agent, a crashy agent).
2. **Fan out** areas A–K as parallel agents. Each writes its evidence to `docs/e2e/<date>-<area>.md` on Coder (commands, task ids, outputs, pass/fail per check) and files a defect list.
3. **Fix loop:** every defect gets an owner agent (code on Coder, full gate, CI images, prod bump); the area re-runs its failed checks.
4. **Report:** `docs/e2e/<date>-report.md`, a per-capability pass/fail table linking the evidence.
