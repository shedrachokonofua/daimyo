# M1 — Task Spine Implementation Plan

> **For agentic workers:** implement one task at a time. Each task lists the files it owns, the interfaces it consumes and produces, the tests it must add, and its acceptance. Do not edit files owned by another task; if you need a change in another task's interface, report it instead of making it.

**Goal:** `daimyoctl run seven30/marrow/echo.say` completes in a Kata (locally: kind + runc) pod, the agent container holds no secret, and killing `daimyo-server` mid-task still ends in `succeeded` after adoption.

**Architecture:** One Rust workspace (§19). `daimyo-server` composes the API, engine, and controller roles; state in PostgreSQL with RLS, events through a transactional outbox to NATS JetStream, agents in pods spoken to over A2A 0.3.0 JSON-RPC, credentials only in `daimyo-sidecar`.

**Tech stack:** Rust 2024 (tokio, axum, hyper, sqlx, kube, async-nats, cedar-policy, jsonschema, jsonwebtoken, ulid, tracing), Python 3.12 (`a2a-sdk`), PostgreSQL 17, NATS 2.11 JetStream, MinIO (S3) for dev, kind for e2e.

**Spec:** `docs/specs/2026-10-06-daimyo-v1-design.md` (cited as §N). The spec is authoritative; this plan fixes the details the spec leaves open.

## Global constraints

- Rust edition 2024, `rust-version = "1.97"`. All dependency versions live in root `[workspace.dependencies]`; member crates use `{ workspace = true }`.
- Crate and binary names exactly as §19.
- CRD group/version `daimyo.shdr.ch/v1alpha1`; labels `daimyo.shdr.ch/{org,project,agent,task}`.
- NATS subjects and CloudEvent types exactly as §12.1–12.2; `Nats-Msg-Id` = CloudEvent `id`.
- Agent env vars exactly as §13.3; sidecar ports 15001 (model), 15002 (git), 15003 (Daimyo API), 15004 (http); agent port 8080.
- Errors: RFC 9457 `application/problem+json`, `type` = `https://daimyo.home.shdr.ch/errors/<slug>`, slugs and statuses exactly as §16.
- Failure reasons exactly as §8.6. Quota rejections use reason `limits`; budget rejections use `budget`.
- IDs: task IDs are ULIDs rendered as 26-char Crockford strings; revision IDs are `r-<n>` with `n` per agent starting at 1.
- Never log tokens, keys, header values, or grant contents. `Debug` impls for secret-bearing types print `***`.
- `sqlx` queries live only in `daimyo-store`, use the compile-time macros, and the `.sqlx/` offline cache is committed; CI builds with `SQLX_OFFLINE=true`.
- Tests needing PostgreSQL/NATS/MinIO use the dev stack (`deploy/dev/compose.yaml`) via env `DAIMYO_TEST_DATABASE_URL`, `DAIMYO_TEST_NATS_URL`, `DAIMYO_TEST_S3_URL`; each test creates its own database (`daimyo_test_<ulid>`) or NATS stream prefix so tests run in parallel.
- Every `pub` item has a one-line doc comment stating its contract.

## Decisions this plan adds to the spec

| # | Decision |
|---|---|
| P1 | Issuer → principal kind: an issuer entry whose `principal.prefix` is `user:` yields `Principal::User`; any other prefix yields `Principal::Service`. |
| P2 | `ConfigBundle` is one resource per bundle with append-only `spec.versions: [{version, contents}]`; `Agent.spec.config` picks `{bundle, version}`. |
| P3 | Schema refs `configmap://<name>/<key>` resolve against ConfigMaps in the agent's `org-<org>` namespace; inline JSON Schema objects are also accepted. |
| P4 | Task-token signing goes through a `Signer` trait: `TransitSigner` (OpenBao Transit, prod) and `LocalSigner` (ES256 PEM, dev/tests). Secrets go through `SecretStore`: `OpenBaoKv` (prod) and `StaticSecrets` (dev/tests). |
| P5 | The engine reaches agent pods by pod IP on port 8080. aether needs a NetworkPolicy allowing `daimyo-system` → `<org>-tasks:8080` (tracked for the deploy phase). |
| P6 | Database roles: `daimyo_api` (RLS enforced, `SET LOCAL app.org_id`) and `daimyo_engine` (`BYPASSRLS`, every query filters `org_id`). Migrations run as the owner role `daimyo`. `org_id` is the org's name (text). |
| P7 | NATS: the server config maps each org to NATS connection options (URL + optional creds file). Dev uses one account for all orgs. |
| P8 | SSE (`/v1/tasks/{id}/events`) replays from `task_events` in PostgreSQL after `Last-Event-ID`, then tails JetStream; SSE `id` = per-task `sequence`. |
| P9 | Grants file (`/grants/grants.json` in Secret `task-<id>-grants`) format is `GrantsFile` in `daimyo-types` (below). |

## Shared contracts (owned by Task 0, consumed by everyone)

### `daimyo-types`

```rust
// ids.rs
pub struct OrgName(String);      // ^[a-z][a-z0-9-]{1,30}$
pub struct ProjectName(String);  // same pattern
pub struct AgentName(String);    // same pattern
pub struct OperationName(String);// ^[a-z][a-z0-9-]{0,62}$
pub struct TaskId(ulid::Ulid);    // Display/FromStr = 26-char ULID
pub struct RevisionId(String);   // "r-<n>"
// all: Clone, Eq, Hash, Ord, Serialize/Deserialize as string, FromStr validating the pattern, Display, AsRef<str>

// task.rs
#[serde(rename_all = "snake_case")]
pub enum TaskState { Pending, Admitted, Starting, Running, Canceling, Succeeded, NeedsReview, Failed, Canceled, TimedOut, Lost, Rejected }
impl TaskState { pub fn is_terminal(self) -> bool; }
#[serde(rename_all = "snake_case")]
pub enum FailureReason { Start, Crash, Lost, Timeout, Budget, Schema, AgentError, Canceled, Policy, Limits }
pub enum TriggerKind { Api, A2a, Mcp, Trigger, Workflow }  // snake_case
pub struct TriggerInfo { pub kind: TriggerKind, pub by: String }  // by = principal sub

// principal.rs
pub enum Principal {
    User    { org: OrgName, id: String, groups: Vec<String> },  // sub "user:<id>"
    Service { org: OrgName, id: String },                       // sub "<prefix><id>", e.g. "ci:seven30/marrow"
    Task     { org: OrgName, project: ProjectName, agent: AgentName, task: TaskId, revision: RevisionId, act: Option<Actor> },
}
pub struct Actor { pub sub: String, pub act: Option<Box<Actor>> }   // RFC 8693
impl Principal { pub fn org(&self) -> &OrgName; pub fn sub(&self) -> String; }

// problem.rs
pub enum ProblemKind { Unauthenticated, PolicyDenied, NotFound, InvalidInput, RevisionNotReady, Conflict, QuotaExceeded, BudgetExceeded, Unavailable }
pub struct Problem { pub kind: ProblemKind, pub title: String, pub detail: Option<String>, pub extra: serde_json::Map<String, serde_json::Value> }
impl Problem { pub fn status(&self) -> u16; pub fn type_uri(&self) -> String; pub fn to_json(&self) -> serde_json::Value; }

// events.rs — CloudEvents 1.0
pub struct CloudEvent { pub id: String /*ULID*/, pub source: String, pub r#type: String, pub subject: String, pub time: chrono::DateTime<Utc>, pub sequence: i64, pub datacontenttype: String /*application/json*/, pub data: serde_json::Value }
pub const TASK_STATE_V1: &str = "daimyo.task.state.v1"; pub const TASK_EVENT_V1: &str = "daimyo.task.event.v1"; // and the other §12.1 types
pub fn task_subject(org, project, agent, task, kind: TaskSubjectKind /*State|Event*/) -> String;   // §12.2

// contract.rs — agent contract v1 (§13)
pub struct TaskMessage { pub operation: OperationName, pub input: serde_json::Value, pub task: TaskContext }
pub struct TaskContext { pub id: TaskId, pub org: OrgName, pub project: ProjectName, pub agent: AgentName, pub revision: RevisionId, #[serde(rename="configVersion")] pub config_version: u32, pub deadline: DateTime<Utc>, pub trigger: TriggerInfo }
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AgentEvent { Text{text}, Reasoning{text}, ToolCall{id,name,args}, ToolResult{id,ok,summary}, FileChange{path,kind}, Artifact{name,uri}, Checkpoint{label,state}, Done{result: Option<Value>, blocked: Option<Blocked>} }
pub struct Blocked { pub reason: String, pub details: serde_json::Value }
pub mod env { pub const TASK_ID: &str = "DAIMYO_TASK_ID"; /* … all §13.3 names */ }
pub mod ports { pub const MODEL: u16 = 15001; pub const GIT: u16 = 15002; pub const API: u16 = 15003; pub const HTTP: u16 = 15004; pub const AGENT: u16 = 8080; }

// grants.rs (P9)
pub struct GrantsFile { pub task: TaskId, pub grants: Vec<IssuedGrant> }
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum IssuedGrant {
    Model     { name: String, upstream: url::Url, token: SecretString },
    DaimyoApi { upstream: url::Url, token: SecretString },
    // Git and Http variants are added in M2.
}
pub struct SecretString(String);   // Serialize as the raw string, Debug prints "***", expose() -> &str

// crd.rs — kube::CustomResource derives, group daimyo.shdr.ch, version v1alpha1
Org (cluster-scoped), Project, Agent, ConfigBundle (namespaced) with spec fields exactly as §6.1 examples and P2/P3, and a shared `status.conditions: Vec<Condition>` (type, status, reason, message, lastTransitionTime).
```

### `daimyo-store` (PostgreSQL)

Migrations `crates/daimyo-store/migrations/0001_init.sql` create roles-agnostic schema (role creation is in `deploy/dev/initdb.sql` and the Helm chart), tables, RLS policies, and grants:

| Table | Columns (all tables carry `org_id text not null`) |
|---|---|
| `orgs` | `org_id pk`, `spec jsonb`, `generation bigint`, `updated_at` |
| `projects` | `org_id`, `name`, `spec jsonb`, pk `(org_id,name)` |
| `agents` | `org_id`, `project`, `name`, `spec jsonb`, `generation bigint`, `next_revision int`, pk `(org_id,name)` |
| `config_bundles` | `org_id`, `name`, `version int`, `contents jsonb`, pk `(org_id,name,version)` |
| `revisions` | `org_id`, `agent`, `id text` (`r-n`), `content_hash text`, `compiled jsonb`, `ready bool`, `conditions jsonb`, `created_at`, pk `(org_id,agent,id)` |
| `agent_endpoints` | `org_id`, `agent`, `name`, `revision`, `canary_revision null`, `canary_weight int null`, pk `(org_id,agent,name)` |
| `tasks` | `id text pk` (ULID), `org_id`, `project`, `agent`, `operation`, `revision`, `state text`, `failure_reason text null`, `input jsonb`, `result jsonb null`, `blocked jsonb null`, `trigger jsonb`, `principal text`, `act jsonb null`, `deadline timestamptz`, `lease_owner text null`, `lease_expires_at timestamptz null`, `backend_handle jsonb null`, `session_id text null`, `created_at`, `updated_at`, `ended_at null`, `next_sequence bigint not null default 1` |
| `task_events` | `task_id`, `org_id`, `sequence bigint`, `event jsonb` (CloudEvent), `created_at`, pk `(task_id,sequence)` |
| `grants_issued` | `id text pk`, `org_id`, `task_id`, `name`, `kind`, `external_ref text null` (e.g. LiteLLM key id), `expires_at`, `revoked_at null` |
| `idempotency_keys` | `org_id`, `scope text`, `key text`, `resource_id text`, `created_at`, pk `(org_id,scope,key)` |
| `outbox` | `id bigserial pk`, `org_id`, `subject text`, `event jsonb`, `created_at`, `published_at null` |
| `sessions` | `id text pk`, `org_id`, `agent`, `created_at` (D18: no code paths) |

RLS: every table `ENABLE ROW LEVEL SECURITY` with policy `org_id = current_setting('app.org_id', true)`. `daimyo_api` gets DML on all tables; `daimyo_engine` has `BYPASSRLS`.

```rust
pub struct Store { api: PgPool, engine: PgPool }
impl Store {
    pub async fn connect(api_url: &str, engine_url: &str) -> Result<Self>;
    pub async fn migrate(owner_url: &str) -> Result<()>;
    pub async fn org_tx(&self, org: &OrgName) -> Result<Transaction<'_, Postgres>>; // api pool + SET LOCAL app.org_id
    pub async fn engine_tx(&self) -> Result<Transaction<'_, Postgres>>;
    pub async fn try_advisory_lock(&self, key: LockKey) -> Result<Option<AdvisoryLockGuard>>; // D17; session-level lock on a dedicated connection
}
pub enum LockKey { Outbox, Controller, Timers, Adoption, Sweeps }
```

Query modules (free functions taking `&mut PgConnection`): `orgs`, `projects`, `agents`, `config_bundles`, `revisions`, `endpoints`, `tasks`, `task_events`, `grants`, `idempotency`, `outbox`. Task 0 implements the functions the M1 tasks below list under **Consumes: store**; later tasks add their own functions in the module they need and regenerate `.sqlx/`.

Task transition helper (the only way task state changes):

```rust
pub async fn tasks::transition(conn, task: &TaskId, from: TaskState, to: TaskState, reason: Option<FailureReason>, patch: TaskPatch, event: CloudEvent, subject: &str) -> Result<Transitioned, StoreError>;
// One UPDATE … WHERE id=$1 AND state=$from (StoreError::StaleState if 0 rows), INSERT task_events with sequence = next_sequence, INSERT outbox — caller supplies the tx.
```

### Dev stack — `deploy/dev/compose.yaml`

`postgres:17` (initdb creates roles `daimyo`, `daimyo_api`, `daimyo_engine` with password `daimyo`), `nats:2.11 -js`, `minio` (bucket `daimyo-dev`). `Taskfile.yml` targets: `dev:up`, `dev:down`, `test` (`cargo test --workspace`), `sqlx:prepare`.

---

## Task 0 — Workspace, types, store, dev stack

**Files:** `Cargo.toml`, `rust-toolchain.toml`, `.gitignore`, `Taskfile.yml`, `deploy/dev/{compose.yaml,initdb.sql}`, `crates/*/Cargo.toml` + `src/lib.rs` for **every** crate in §19 and `bins/*/Cargo.toml` + `src/main.rs` for every binary (empty modules with a crate doc comment; dependencies declared so later tasks never edit `Cargo.toml` of another crate or the root), `crates/daimyo-types/**`, `crates/daimyo-store/**`, `.sqlx/`, `.gitlab-ci.yml` (fmt, clippy `-D warnings`, test with services postgres/nats/minio).

**Tests:**
- `daimyo-types`: ID patterns accept/reject boundaries; `TaskId` round-trips; `TaskState::is_terminal` exactly for the 7 terminal states; `AgentEvent` serializes to the §13.4 shapes; `SecretString` Debug is `***`; `Problem` status/type for every kind (§16 table).
- `daimyo-store`: migrations apply to an empty DB; RLS: with `app.org_id='a'` the api role cannot read or insert org `b` rows; `tasks::transition` rejects a stale `from` and appends task_events + outbox atomically; sequences are gapless per task; advisory lock is exclusive across two pools.

**Acceptance:** `task dev:up && cargo test --workspace` passes; `cargo clippy --workspace -- -D warnings` clean.

## Task 1 — `daimyo-identity`

**Consumes:** types (`Principal`, `OrgName`), store (`orgs::get`).
**Produces:**
```rust
pub struct IssuerConfig { pub issuer: Url, pub audiences: Vec<String>, pub principal_claim: String, pub principal_prefix: String, pub groups_claim: Option<String> }
pub struct Authenticator { /* JWKS cache per issuer, refresh on unknown kid, min refresh interval 30 s */ }
impl Authenticator {
    pub fn new(http: reqwest::Client, task_issuer: TaskTokenVerifier) -> Self;
    pub async fn authenticate(&self, org: &OrgName, issuers: &[IssuerConfig], bearer: &str) -> Result<Principal, AuthError>;
    // Task tokens (iss = Daimyo's org issuer) verify against the local JWKS without HTTP.
}
#[async_trait] pub trait Signer: Send + Sync { async fn sign_es256(&self, org: &OrgName, signing_input: &[u8]) -> Result<(String /*kid*/, Vec<u8> /*raw r||s*/)>; async fn jwks(&self, org: &OrgName) -> Result<serde_json::Value>; }
pub struct LocalSigner; pub struct TransitSigner; // P4
pub struct TaskTokenIssuer { pub fn new(base_url: Url, signer: Arc<dyn Signer>) -> Self; pub async fn issue(&self, claims: TaskClaims) -> Result<String>; pub fn issuer_url(&self, org) -> Url; pub async fn discovery(&self, org) -> Value; pub async fn jwks(&self, org) -> Value; }
pub struct TaskClaims { pub org, project, agent, task: TaskId, revision, operation, trigger: TriggerInfo, aud: String, exp: DateTime<Utc>, act: Option<Actor> }
```
**Tests:** valid token → right `Principal` kind (P1) and groups; wrong `aud`, untrusted `iss`, expired, `nbf` in future, bad signature → `AuthError`; unknown `kid` triggers one JWKS refresh; issued task token verifies and maps to `Principal::Task` with `sub = task:<org>/<project>/<agent>/<task>` and `exp = deadline + 5 min`; `TransitSigner` against a wiremock Transit (`/v1/transit/sign/daimyo-<org>` with `marshaling_algorithm=jws`).

## Task 2 — `daimyo-authz`

**Consumes:** types.
**Produces:** Cedar schema file `crates/daimyo-authz/schema.cedarschema` (entities and actions of §7.4), baseline policies `baseline.cedar` (§7.4 rules 1–3), and
```rust
pub struct Authorizer { pub fn new(org_policies: &[(String /*id*/, String /*cedar text*/)]) -> Result<Self>; pub fn authorize(&self, req: &AuthzRequest) -> Decision; }
pub struct AuthzRequest { pub principal: Principal, pub action: Action, pub resource: Resource, pub context: AuthzContext }
pub enum Action { AgentInvoke, AgentRead, TaskRead, TaskCancel, /* … all §7.4 */ }
pub enum Resource { Operation{org,project,agent,operation}, Task{org,project,agent,task, owner: String}, Agent{org,project,agent}, /* others added by later milestones */ }
pub struct AuthzContext { pub calls: Vec<String> /* "agent.op" allowed for Task principals */, pub sandboxes: Vec<String> }
pub struct Decision { pub allowed: bool, pub policy_ids: Vec<String> }
```
Default: users and services of the org are permitted `agent::invoke`, `agent::read`, `task::read`, `task::cancel` within their org unless an org policy forbids; `Task` principals only per rule 2.
**Tests:** cross-org denied regardless of org policies (rule 1); task principal invoking an operation not in `calls` denied; org `forbid` overrides default permit; `Decision.policy_ids` names the determining policies.

## Task 3 — `daimyo-a2a`

**Consumes:** types (`TaskMessage`, `AgentEvent`).
**Produces:** A2A 0.3.0 JSON-RPC types (Message, Part (text/data), Task, TaskStatus, TaskState, TaskStatusUpdateEvent, TaskArtifactUpdateEvent, AgentCard, JSON-RPC envelope/errors) and
```rust
pub struct A2aClient { pub fn new(http: reqwest::Client, base: Url) -> Self;
  pub async fn card(&self) -> Result<AgentCard>;
  pub async fn ready(&self) -> Result<bool>;                      // GET /readyz
  pub async fn message_stream(&self, msg: &TaskMessage) -> Result<A2aStream>;   // POST / message/stream, SSE
  pub async fn resubscribe(&self, task_id: &str) -> Result<A2aStream>;
  pub async fn cancel(&self, task_id: &str) -> Result<()>;
  pub async fn get(&self, task_id: &str) -> Result<Task>; }
pub type A2aStream = Pin<Box<dyn Stream<Item = Result<StreamItem>> + Send>>;
pub enum StreamItem { Started { task_id: String }, Event(AgentEvent), Terminal(Terminal) }
pub enum Terminal { Result(Value), Blocked(Blocked), Failed { message: String }, Canceled }
```
Mapping: the message's single data part is the `TaskMessage`; `status-update` events carrying a data part decode to `AgentEvent`; the final event (`final: true`) maps to `Terminal` per §13.4. Also `pub mod testing` with an in-process echo agent server (axum) implementing the contract, used by the engine's `FakeBackend` and conformance later.
**Tests:** round-trip against `testing::EchoAgent`: stream yields Started, ≥1 Event, Terminal::Result equal to input; cancel mid-stream yields Terminal::Canceled; resubscribe after disconnect resumes; malformed event → error, not panic.

## Task 4 — `daimyo-sidecar` (binary)

**Consumes:** types (`GrantsFile`, `IssuedGrant`, ports).
**Produces:** binary that reads `/grants/grants.json` (path overridable by `DAIMYO_GRANTS_FILE`), binds `127.0.0.1` only, serves `/readyz` on 15000, and for M1: `model` → 15001 reverse proxy to `upstream` adding `Authorization: Bearer`; `daimyo_api` → 15003 to `upstream` adding `Authorization: Bearer <task token>`. Strips any inbound `Authorization` header first. One `tracing` span per request (method, path, status, bytes, latency) — never header values. Exits 0 when SIGTERM or when `DAIMYO_AGENT_PID`… (Kubernetes native sidecar termination handles exit; implement graceful SIGTERM).
**Tests:** proxied request reaches upstream with the injected header and without the client's header; streaming (SSE) bodies are passed through unbuffered; logs captured during a request contain no token substring; binds fail on non-loopback config.

## Task 5 — `daimyo-launcher`

**Consumes:** types, a2a.
**Produces:**
```rust
pub struct LaunchSpec { pub task: TaskContext, pub image: String /*by digest*/, pub resources: Resources, pub env: BTreeMap<String,String>, pub grants: GrantsFile, pub config_bundle: Value, pub deadline: DateTime<Utc>, pub sidecar_image: String, pub namespace: String }
pub struct Handle(pub serde_json::Value);   // persisted in tasks.backend_handle
#[async_trait] pub trait Backend: Send + Sync {
  async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url /*agent base*/), LaunchError>;  // includes readiness wait (120 s)
  async fn locate(&self, h: &Handle) -> Result<Option<Url>>;       // None = gone (adoption → lost)
  async fn finish(&self, h: &Handle) -> Result<()>;                // delete pod, Secret, ConfigMap; idempotent
}
pub struct KataPodBackend { pub fn new(client: kube::Client, cfg: KataConfig) -> Self }  // §8.3 exactly
pub struct FakeBackend { /* runs a2a::testing::EchoAgent per task on 127.0.0.1:0 */ }
```
KataPodBackend: Secret `task-<id>-grants` (key `grants.json`), ConfigMap `task-<id>-config` (`bundle.json`), Pod `task-<id>` per §8.3 (native sidecar init container with `restartPolicy: Always`, readiness probe `/readyz` on 15000; agent readiness `/readyz` 8080; `runtimeClassName` from config, default `kata`; `activeDeadlineSeconds` = deadline + 300; `automountServiceAccountToken: false`; restricted securityContext; `emptyDir` workspace with `sizeLimit`). `LaunchError::Start` on 120 s timeout or pod failure.
**Tests:** pod manifest snapshot test (`insta`) asserting the §8.3 invariants (agent container has no volume mount of the grants Secret, no env value from a Secret, runtimeClass, deadlines, labels); kube API mocked with `tower-test` for create/delete idempotency; FakeBackend start→A2A works.

## Task 6 — `daimyo-events`

**Consumes:** types, store (`outbox::fetch_unpublished`, `outbox::mark_published`, `task_events::list_after`).
**Produces:**
```rust
pub struct NatsRouter { pub async fn connect(cfg: &NatsConfig) -> Result<Self>; pub fn for_org(&self, org: &OrgName) -> &async_nats::jetstream::Context; }  // P7
pub async fn ensure_streams(js: &Context, org: &OrgName) -> Result<()>;  // TASKS, WORKFLOWS, TRIGGERS per §12.2 retention
pub struct OutboxPublisher { pub fn new(store: Store, nats: NatsRouter) -> Self; pub async fn run(self, shutdown: CancellationToken); } // holds LockKey::Outbox; batches of 100; Nats-Msg-Id = event.id; mark published after ack
pub fn task_event_stream(store: Store, nats: NatsRouter, org: OrgName, task: TaskId, after: Option<i64>) -> impl Stream<Item = Result<CloudEvent>>; // P8; ends after the terminal state event
```
**Tests:** a committed outbox row appears on JetStream exactly once even when the publisher is killed between publish and mark (dedupe window); only one of two publishers holds the lock; `task_event_stream` with `after = n` yields `n+1..` from PG then live events, with no gap or duplicate at the boundary, and completes after the terminal event.

## Task 7 — `daimyo-config`

**Consumes:** types (CRDs), store (`orgs`, `projects`, `agents`, `config_bundles`, `revisions`, `endpoints` upserts).
**Produces:**
```rust
pub fn compile_revision(agent: &Agent, bundle_contents: &Value, schemas: &SchemaResolver) -> Result<CompiledRevision, Vec<Condition>>; // pure
pub struct CompiledRevision { pub image: String, pub contract: String, pub operations: Vec<CompiledOperation /*name, input_schema, output_schema, deadline*/>, pub resources, pub grants: Vec<GrantSpec>, pub sandboxes: Vec<String>, pub calls: Vec<String>, pub config: ConfigRef, pub config_contents: Value, pub content_hash: String /* sha256 of canonical JSON */ }
pub struct Controller { pub fn new(kube: kube::Client, store: Store) -> Self; pub async fn run(self, shutdown: CancellationToken); }  // holds LockKey::Controller; watches Org/Project/Agent/ConfigBundle in org-* namespaces
pub async fn resolve_endpoint(conn, org, agent, endpoint: &str, rng: &mut impl Rng) -> Result<RevisionId, ResolveError>; // canary weight applied (§6.2, §15.3)
```
Ready rules (§6.2): image is a digest (`@sha256:`), every schema compiles (`jsonschema`), bundle version exists, operations unique. A change producing an identical `content_hash` creates no new revision. Status conditions `Ready`/`Compiled` written back to the CR.
**Tests:** tag-only image → not ready with condition reason `ImageNotDigest`; bad schema → `SchemaInvalid`; same inputs → same hash, no new revision; bundle version bump → new revision `r-(n+1)`; `revision: latest` resolves to newest ready; canary weight 0/100 boundaries.

## Task 8 — `daimyo-broker`

**Consumes:** types (`GrantsFile`, `IssuedGrant`), identity (`TaskTokenIssuer`, `TaskClaims`), store (`grants::insert`, `grants::mark_revoked`), config (`GrantSpec`).
**Produces:**
```rust
#[async_trait] pub trait ModelKeys: Send + Sync { async fn create(&self, req: ModelKeyRequest) -> Result<(String /*key id*/, SecretString)>; async fn delete(&self, key_id: &str) -> Result<()>; }
pub struct LiteLlm { pub fn new(base: Url, admin_key: SecretString) -> Self }  // POST /key/generate {max_budget, duration, models, metadata}; POST /key/delete
pub struct Broker { pub fn new(models: Arc<dyn ModelKeys>, issuer: Arc<TaskTokenIssuer>, cfg: BrokerConfig) -> Self;
  pub async fn mint(&self, conn, task: &TaskContext, grants: &[GrantSpec], operation: &OperationName) -> Result<GrantsFile>;   // records grants_issued
  pub async fn revoke(&self, conn, task: &TaskId) -> Result<()>; }   // idempotent
```
**Tests:** wiremock LiteLLM receives `max_budget`, `duration` = deadline+5 min in seconds, `models`, metadata `{org,project,agent,task}`; revoke deletes the key and sets `revoked_at`; a second revoke is a no-op; the daimyo_api grant always present with `aud = "daimyo"`.

## Task 9 — Python SDK and echo agent

**Files:** `sdk/python/daimyo-agent-sdk/**` (uv project, package `daimyo_agent_sdk`), `examples/echo-agent/**` (Dockerfile, `agent.py`, `pyproject.toml`).
**Produces:** `Agent` app (Starlette via `a2a-sdk` 0.3.x server components; if the pinned `a2a-sdk` lacks 0.3.0 `message/stream` the SDK implements the JSON-RPC surface directly, §22) serving `/readyz`, `/status`, `/.well-known/agent-card.json`, `POST /`; decorator `@agent.operation("say", input_schema=..., output_schema=...)` for async handlers receiving `(ctx, input)` where `ctx.emit(event)`, `ctx.cancelled`, `ctx.task` (TaskContext), `ctx.config` (bundle), `ctx.model_base_url`; handler return → result, `raise Blocked(reason, details)` → blocked; cancellation honoured within 60 s; job mode = same API without model access. Echo agent: operation `say` returns `{"echo": input}` after emitting one `text` event.
**Tests:** pytest against the ASGI app: card lists operations; stream yields status-update events then a final result; cancel ends with `canceled`; `/status` busy while running; `Blocked` maps to the blocked data part.

## Task 10 — `daimyo-engine`

**Consumes:** everything above.
**Produces:**
```rust
pub fn next_state(from: TaskState, input: TaskInput) -> Result<(TaskState, Option<FailureReason>), Illegal>;  // pure §8.1 table
pub enum TaskInput { Admit, Reject(FailureReason), Launched, StartFailed, Streamed, Result{valid: bool}, Blocked, AgentFailed, Cancel{deadline: bool}, CancelDone{deadline: bool}, PodGone, LimitExceeded, BudgetExceeded }
pub struct Engine { pub fn new(deps: EngineDeps) -> Self; pub async fn run(self, shutdown: CancellationToken); }   // supervises admitted tasks, leases, adoption, deadline timers
pub struct Admission { pub async fn create_task(&self, principal: &Principal, req: CreateTask) -> Result<TaskView, Problem>; pub async fn cancel(&self, principal: &Principal, task: &TaskId) -> Result<TaskView, Problem>; }
```
Behaviour exactly §8.2–8.5 (admission order; at-most-once; lease 10 s renew/30 s TTL; adoption reattaches with `tasks/resubscribe` or marks `lost`; cancel → `tasks/cancel`, 60 s grace, delete; deadline → `timed_out`; caps §8.5). M1 quota check: concurrent tasks per org from `Org.spec.quotas.concurrentTasks` (default 10, §17).
**Tests:** `proptest` over random `TaskInput` sequences: only §8.1 edges; terminal states absorb; every terminal transition enqueues revocation + finish; integration with FakeBackend: happy path, schema-invalid result → `failed/schema`, blocked → `needs_review`, deadline → `timed_out`, idempotency key returns same task, kill engine A mid-task → engine B adopts and task `succeeded`, delete backend instance mid-task → `lost`.

## Task 11 — `daimyo-api`

**Consumes:** identity, authz, engine (`Admission`), events (`task_event_stream`), store.
**Produces:** axum `Router` with M1 routes: `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/operations/{op}/tasks` (requires `Idempotency-Key`), `GET /v1/tasks`, `GET /v1/tasks/{id}`, `GET /v1/tasks/{id}/events` (SSE, `Last-Event-ID`), `POST /v1/tasks/{id}:cancel`, `GET /v1/orgs/{org}/agents[/{agent}]`, `GET /orgs/{org}/.well-known/openid-configuration`, `GET /orgs/{org}/jwks.json`, `/healthz`, `/readyz`, `/v1/openapi.json` (utoipa). Problem responses per §16. Request IDs and JSON logs.
**Tests:** tower `oneshot` tests: 401 without token; 403 cross-org; 422 schema-invalid input with `errors`; 409 revision-not-ready; same `Idempotency-Key` returns the same task id; SSE resumes after `Last-Event-ID`.

## Task 12 — `daimyo-server` and `daimyoctl`

**daimyo-server:** config from file + env (`DAIMYO_CONFIG_FILE`), tasks migrations (flag), starts api + engine + controller + outbox publisher with graceful shutdown; `--roles api,engine,controller`.
**daimyoctl (M1 subset):** `login` (OIDC device flow, token cached in `~/.config/daimyoctl/`), `agents ls|get`, `task <org>/<project>/<agent>.<op> -f input.json [--follow]`, `tasks ls|get|events|cancel`. `--server`, `--token` overrides.
**Tests:** `daimyoctl run --follow` against an in-process server + FakeBackend prints events and exits 0 on `succeeded`, non-zero otherwise.

## Task 13 — Images, Helm chart, kind e2e

**Files:** `Dockerfile` (multi-stage: server, sidecar, ctl), `examples/echo-agent/Dockerfile`, `deploy/helm/daimyo/**` (server Deployment ×2, Service `daimyo-api`, RBAC §18.2, CRDs generated from `daimyo-types` via `cargo run -p daimyo-server -- crds`, NATS subchart, CNPG `Cluster` `daimyo-pg` optional), `deploy/kind/**`, `scripts/e2e.sh`.
**Acceptance (local M1 gate):** `scripts/e2e.sh` creates a kind cluster with RuntimeClass `kata` → handler `runc`, installs the chart with dev Postgres/NATS, applies Org/Project/Agent for `seven30/marrow/echo`, tasks `daimyoctl run seven30/marrow/echo.say -f in.json --follow` → `succeeded`; asserts the agent container's env and mounted files contain no grant token; deletes the server pod mid-task of a slow echo (`sleep` input) and asserts the task still ends `succeeded`.

## Execution waves

| Wave | Tasks | Notes |
|---|---|---|
| 0 | 0 | Contracts; everything else depends on it |
| 1 | 1–9 in parallel | Each owns only its crate/dir; separate `CARGO_TARGET_DIR` per agent |
| 2 | 10, 11, 12 | Engine first, then API/server/ctl |
| 3 | 13 | Local M1 gate |

## Self-review

- Spec coverage for M1 (§21 row M1): store ✔ T0, identity ✔ T1, authz baseline ✔ T2, config controller ✔ T7, KataPodBackend ✔ T5, sidecar + model grant ✔ T4/T8, REST tasks + SSE ✔ T11/T6, outbox + JetStream ✔ T6, echo agent + Python SDK ✔ T9, acceptance ✔ T13 (aether task is the deploy phase).
- Deferred to later milestones by the spec: git/http grants, ledger, archive, audit chain (M2); sandboxes (M3); workflows/triggers (M4); A2A facade/MCP/TS SDK/conformance (M5).
