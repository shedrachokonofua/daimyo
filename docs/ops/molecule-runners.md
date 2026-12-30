# Molecule runners

The molecule runner pool runs agents whose harness is `kind: molecule` as wasm
component instances (molecule's stock `molecule-agent`) inside `daimyo-molecule`
wasmtime runners — no pod, no Kata VM, no Kubernetes API call per run. The pool
is a StatefulSet in the release namespace, shared by all orgs (design spec
`docs/specs/2026-10-25-molecule-runtime-design.md`, decisions D-M1/D-M8). One
Helm switch renders and wires everything; nothing about the pool is visible in
any customer-facing resource — customers set `harness.kind: molecule` on their
Agent and nothing else.

## Enabling

```yaml
molecule:
  enabled: true
  agentComponent: molecule-agent@sha256:<hex>   # see "Pinning the agent"
```

The runner image is single-arch (amd64). On a mixed-arch cluster also set
`molecule.nodeSelector` (e.g. `kubernetes.io/arch: amd64`), or a runner can
land on a node that cannot run it.

A runner process holds the runs (and their grants) of every org it serves,
isolated from each other by the wasm sandbox (spec D-M8). Set
`molecule.runtimeClassName` to a VM runtime such as `kata` to also put a VM
between the runners and the node, as task pods have; the pool still shares
one VM per runner, so density and run start-up are unchanged.

That renders, alongside the server:

- StatefulSet `<release>-daimyo-molecule` (`molecule.replicas`, default 2)
  with each pod's run workspaces on an emptyDir sized by
  `molecule.runs.volumeSize` (default 20Gi);
- headless Service `<release>-daimyo-molecule` (clusterIP None, port 8090).
  The engine resolves it on every call and gets one A record per ready runner
  pod — the DNS answer is the live runner set;
- Secret `<release>-daimyo-molecule-token`, generated once (`randAlphaNum 48`)
  and preserved across upgrades via `lookup`. It mounts at
  `/var/run/daimyo/molecule/token` into both the runners and daimyo-server;
  engine → runner calls carry it as a bearer token;
- NetworkPolicy admitting ingress on 8090 from daimyo-server pods only
  (rendered when `networkPolicy.create` is on). Egress is unrestricted:
  runners call LiteLLM, GitLab, MCP servers, the Daimyo API and S3, like task
  pods' sidecars;
- the runner ConfigMap and the server's `[molecule]` section
  (`runners`/`port`/`tokenFile`), plus the `molecule` key in
  `[harness.images]`.

With `molecule.enabled: false` (the default) none of this renders and no
`[molecule]` section exists: a molecule launch then fails with "no molecule
runner pool configured".

`molecule.enabled: true` without `agentComponent` runs the pool but leaves
every molecule agent `Ready=False` (`HarnessImageMissing`) until the pin is
set — the same gate as a missing harness image.

## Pinning the agent

`molecule.agentComponent` pins the wasm agent component by digest, exactly
like a harness image pin (D-M4): revisions record and fingerprint it. A runner
that does not hold the pinned digest answers 409 and the engine tries the next
runner (so a rolling upgrade keeps placing runs); when no runner holds it, a
session or task pinned to an older retired digest (`!= molecule.agentComponent`)
falls back to the pool's current `molecule.agentComponent` while preserving its
pinned revision config, whereas a launch for the current component itself still
fails `start` naming the component.
It is a wasm component digest, not an OCI image: the pre-pull DaemonSet skips
the `molecule` key.

The runner image carries the pin it was built with:

```sh
crane export "$CI_REGISTRY_IMAGE/daimyo-molecule:<sha>" - \
  | tar -xO opt/molecule/components/agents/molecule-agent.sha256
# molecule-agent@sha256:<hex>
```

Copy that string into `molecule.agentComponent` and upgrade. The component
comes from so/molecule at the rev the workspace pins; bumping the runner image
without updating `agentComponent` strands the pool unable to serve new
revisions, so treat both as one deploy.

For a fresh checkout, run `bash scripts/prepare-molecule.sh` before invoking
Cargo directly. It clones the revision pinned in that script
into the ignored `.daimyo-sources/molecule` tree. `.cargo/config.toml` uses
that repo-relative tree for the native Molecule crates. The lint, build,
test and sqlx:prepare tasks, `scripts/cargo.sh`, and CI Rust jobs prepare it
automatically. Docker prepares it once in its source stage and shares the
same tree with the dependency planner/cache, native host, and wasm
component builds so their WIT stays aligned.

Preparation fails without changing an existing tree if its revision, patch
digest or source content differs. Move such a tree aside explicitly rather
than discarding local edits; a failed or interrupted preparation lock must
also be removed explicitly after confirming no preparation is running.

## Model roles and fallbacks

The [example Agent](../../deploy/examples/molecule-models.yaml) declares four
independent roles and grants. Apply the updated Agent CRD before using these
fields. Roll out the matching controller, runner and WASM component together.

```yaml
harness:
  kind: molecule
  models:
    primary: {model: moira/strong, fallbacks: [moira/balanced, moira/flash]}
    decision: {model: gemini/gemini-decision-2, fallbacks: [aether/qwen3-vl-reranker-8b]}
    compaction: moira/flash
    subagent: {model: moira/balanced, fallbacks: [moira/strong]}
```

A string selects one model. A mapping supplies ordered alternatives for that
role alone. Omitted compaction and subagent roles inherit the effective primary
model and its fallbacks, including primary overrides on tasks and operations.
An explicit secondary role has its own cooldowns and never borrows another
role's backups. A child doing compaction uses the compaction role. Both
summary paths use it. Ordinary final replies use the agent's chat role.

Use either `harness.models.primary` or the legacy `harness.model`. The legacy
`fallbackModels` list still works with a string primary. The compiler rejects
conflicting declarations, repeated candidates in a chain and ungranted aliases.
Each request uses the first model grant listing the candidate. Each role
can use the same model with a different fallback order. Check
`molecule.model.role` on model spans, `served_model` on `model_call`, and
`molecule.decision.attempt` for individual decision attempts. Billing follows
the virtual key used by the gateway.

## MCP tools on demand

A small MCP server's tools go into every model request with their full schemas.
For a server that most turns never use, set `onDemand: true` on the grant:

```yaml
grants:
  - name: browser
    mcp:
      url: http://browser-mcp.example.svc:8100/mcp
      onDemand: true
```

The model then sees one line of signatures for that server in
`mcp__daimyo__search_tools` and calls the tools through `mcp__daimyo__call_tool`
or Code Mode. Grants, tool policy and the audit journal do not change.

## Automatic skill selection

New Molecule revisions automatically activate relevant skills when the agent
grants `gemini/gemini-decision-2`. For example, this Agent excerpt enables
routing while keeping `moira/strong` as the model that answers the task.

```yaml
spec:
  harness:
    kind: molecule
    model: moira/strong
  grants:
    - name: models
      model:
        models: [moira/strong, gemini/gemini-decision-2]
        budgetUsd: 5
```

Set `model.gateway: true` on a model grant to route calls through the
server-configured model gateway instead of LiteLLM. Configure the server with
`[modelGateway]` in `daimyo.toml` (Helm: `config.modelGateway`):

```toml
[modelGateway]
upstream = "https://gateway.example/v1"
audience = "gateway-audience"
fundingDomain = "daimyo"
```

Include the base path required by the gateway (for example `/v1`). Molecule
appends `/chat/completions` directly to `upstream`.

When `model.gateway` is `true`:

- The host sends a Daimyo task token, not a LiteLLM key. The token `aud` is
  `modelGateway.audience`. The token carries an `allowance` claim with
  `cap.unit: "usd"`, `cap.amount: budgetUsd`, and
  `domain: modelGateway.fundingDomain`.
- Token `exp` keeps the existing mint deadline plus 5-minute grace rule, so
  session tokens still renew on the 8-hour window. `allowance.id` combines the
  org, the owning task or session ID (session ID for turns inside a session),
  and the grant name. `allowance.exp` uses the permanent task deadline or the
  stored session `expires_at` plus the same 5-minute grace. Every re-issue keeps
  the same `id`, `domain`, and `exp`.
- Molecule (including decision routing) and the sidecar send one request per
  logical model call. They do not retry, fall back, cool down models, or replay
  requests. They return the gateway status, error body, and `Retry-After`
  header unchanged. Streaming responses succeed only at a complete `[DONE]`
  frame. An error frame, a bare close, or an incomplete final frame fails the
  call without a second request.
- A gateway grant creates no LiteLLM key. Daimyo records zero model spend for
  gateway calls when a task or session turn completes. The model gateway holds
  the real spend.
- **Configuration refusals:** A missing `[modelGateway]` server config, or a
  gateway grant without a positive finite `budgetUsd`, fails closed with an
  error. It never falls back to LiteLLM.
- **Shared-limit refusals:** A swarm member, or a workload bound to a shared
  Daimyo budget (a named `Budget` or a session background jobs budget), fails
  closed with an error. Daimyo cannot observe gateway spend to enforce shared
  Daimyo limits.
- Unflagged grants (`gateway: false`, the default) keep LiteLLM behavior.

Apply the updated Agent and Workflow CRDs before setting `model.gateway: true`.

For a custom LiteLLM decisions alias, set `spec.harness.models.decision`
and include that alias in a model grant. Apply the updated Agent CRD before
using this field. The compiler rejects an ungranted override and includes
the resolved alias in task key narrowing. The runner uses the first grant
that includes the decision alias and reads its live virtual key on each
request. Use a separate model grant after the primary grant for a distinct
budget. The gateway must allow every alias for its assigned key. The aliases
`aether/qwen3-vl-reranker-8b` and `local/skill-reranker` use `/v1/rerank` at
that gateway. Other decision aliases use `/v1/decisions`. The entire chain
shares a 500 ms deadline. A transport failure, timeout or unavailable model
can trigger a backup. A valid low score, tie or authorization refusal ends
selection without activating a skill.

Only grant a decision model approved to receive excerpts of the task, recent
assistant text, tool output, and skill names and descriptions, including for
child agents. These excerpts can contain sensitive data. Remove the alias
from grants and clear any explicit override to disable automatic selection.
Recompile the revision after changes. Older pinned bundles without routing
metadata retain manual skill loading.

Molecule checks the assignment and changed evidence before inference.
It requests at most one skill on a unique score of 0.8 or higher. Check
`molecule.skill.route` spans for the selected model, outcome, confidence
and reported input tokens. If the gateway fails, the scores are ambiguous,
or the 500 ms timeout expires, inference proceeds without a recommendation.
Manual `search_skills`, `load_skill` and `read_skill_file` work without Bash.

## Session background jobs

Enabled sessions retain commands, named services and native subagents outside
the per-reply Wasmtime store. A reply finishing or a foreground wait being
canceled leaves those jobs running; session close, expiry and runtime loss do
not. The engine alone admits completion turns. Job origins and completion
receipts use the engine task id, independently of the A2A transport task id.

The runner writes lifecycle reports and admitted-task receipts atomically to
`<workspace>/.daimyo/molecule/job-reports.json`. Idle retries run every two
seconds without invoking a model. Receipts wait for provider context acceptance;
definitive 409 refusals move to bounded `job-reports.rejected.json` evidence
instead of stealing another task's claim. Changed idle spool state is journaled
without splitting an active reply's event journal. New work is refused before
execution when report-retention capacity is exhausted.

Output and stop use authenticated `daimyo/jobs` controls, not model turns. A
service's readiness result does not imply exit; nonzero command exits remain
failed jobs with retained output. Parent reply completion waits for the root
execution signal, not an event channel that background children still hold.

## Restricted Git writes

A Git write grant can set `refs`, `expectedOldSha` or `allowPushOptions:
false`. The runner that holds the run enforces these on every push, before any
byte reaches the forge. It can also prove a fast-forward from the pushed
commits, but the compiler still rejects `fastForwardOnly` grants for every
runtime.

`/healthz` lists what a runner enforces in `gitRestrictions`: `refs`,
`expectedOldSha`, `fastForwardOnly`, `allowPushOptions`. A missing field means
none. The server checks each restriction that a grant sets:

- A launch or resume sends a restricted grant only to a runner that lists all
  its restrictions, and tries the next runner otherwise. A live grant refresh
  checks the run's own runner first. Each admitted launch logs `restricted git
  grant admitted` with the agent, workload, runner and restriction names.
  On replacement, the runner logs the same event for each restricted grant
  it accepts. The `runner` field identifies that process by its boot ID.
- A task or session submission is refused (`scoped_git_unsupported_runtime`)
  when no runner lists the restrictions. The detail names the missing ones.
- The Agent is `Ready=False` (`GitRestrictionUnsupported`) in the same case.
  The controller checks again every 30 seconds, so it recovers without an
  edit.

During a rolling upgrade, old and new servers and runners can run together. A
new server never sends a restricted grant to an old runner. An old server
refuses restricted grants on molecule itself. Unrestricted grants are not
affected. While only some runners are new, restricted runs use those alone, so
expect them to wait when those runners are full.

## Sizing

Per runner, `molecule.maxRuns` (default 32) bounds the runs it holds at once
(a hot session counts while it holds its workspace). Past that the runner
answers 503 and the engine retries another runner, then retries with backoff
until the task deadline — a full pool delays starts, it does not fail them.
Each run's wasm memory caps at the agent's `resources.memory` (default 2 GiB)
but is committed lazily, so the default pod resources (500m/2Gi requests, 4
CPU/8Gi limits) are a starting point: watch real usage and set
`molecule.resources` from it. Run disk (workspaces, journals, snapshots) is
bounded only by the emptyDir's `molecule.runs.volumeSize`, shared by all runs
on one runner — raise it before raising `maxRuns`. `molecule.contextWindow`
sets the fallback context window used when the model gateway's `/models`
endpoint does not report `max_input_tokens` for the agent's model;
`molecule.spawnMaxDepth` and `molecule.spawnMaxConcurrency` tune subagent limits.

## Health

```sh
kubectl -n daimyo-system get pods -l app.kubernetes.io/component=molecule
kubectl -n daimyo-system get pod <release>-daimyo-molecule-0 \
  -o jsonpath='{.status.conditions}'   # Ready via GET /healthz
```

`/healthz` answers `{"bootId": "<ulid>", "agents": ["sha256:<hex>", …],
"gitRestrictions": ["refs", …]}`: each runner boot mints a new boot id,
`agents` lists the agent components the runner holds, which must include
`molecule.agentComponent`, and `gitRestrictions` is described under
[Restricted Git writes](#restricted-git-writes).
The headless Service publishes only ready pods
(`publishNotReadyAddresses: false`), so
`kubectl -n daimyo-system get endpoints <release>-daimyo-molecule` is the live
set the engine sees.

## Restarts

Liveness is pinned to a runner instance: handles carry the runner's address
and boot id. When a runner pod dies or restarts, its address leaves the
Service or answers with a new boot id, so every run it held reads as lost:

- one-shot tasks end `lost`;
- a session's in-flight turn ends `lost` and the session goes `cold`; the next
  message relaunches from the last committed journal chain. Session state and
  workspace are journaled to the org's S3 bucket at every turn, so a restart
  loses nothing a session has committed — it resumes from the last finished
  turn.

The emptyDir is gone with the pod; that is by design, the journal is the
durable copy. A container restart keeps the emptyDir, so a runner clears its
runs directory at start: those runs belonged to the previous boot. Runs no
engine ever finishes are reaped by the runner past their deadline + 5 min.

## What customers see

Only `harness.kind: molecule` (and the usual harness fields). No runner
detail, pool name or token appears in any Agent, Task or Session resource, and
the pool needs no per-org setup.
