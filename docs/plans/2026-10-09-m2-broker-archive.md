# M2 — Broker and Archive Implementation Plan

> **For agentic workers:** implement one task at a time; each task owns the paths listed. Read the M1 plan's Global constraints and Decisions — they still apply.

**Goal (spec §21 M2):** `git` and `http` grants, revocation sweep, ledger and budgets, quotas, task archive, audit chain, metrics and traces. Local gate: an echo-style agent pushes a branch through the git grant to a test Git HTTP server, spend is recorded, and a budget overrun is rejected at admission. Production gate (Marrow `shape` opens an MR in `plan-artifacts`) tasks in the aether phase.

**Spec:** `docs/specs/2026-10-06-daimyo-v1-design.md` §8.2 (steps 5–6), §8.4, §9, §15.1, §15.2, §15.4, §16, §17. **Previous plan:** `docs/plans/2026-10-08-m1-task-spine.md`.

## Decisions this plan adds

| # | Decision |
|---|---|
| Q1 | `SecretStore` trait (P4) lives in `daimyo-broker`: `async fn read(&self, path: &str, key: &str) -> Result<SecretString>`; impls `OpenBaoKv` (KV v2, `GET /v1/<mount>/data/<path>`, token from file) and `StaticSecrets` (map, dev/tests). The org GitLab bot token is `orgs/<org>/gitlab` key `token`. |
| Q2 | Git grant upstream is the org's GitLab base URL from `Org.spec.git.baseUrl` (new optional field; default from server config). The sidecar forwards only `/<repo>.git/info/refs`, `/<repo>.git/git-upload-pack`, `/<repo>.git/git-receive-pack` (the latter rejected for `access: read`) and injects HTTP Basic `oauth2:<token>`. |
| Q3 | Ledger rows: one per task (`org_id, project, agent, task_id, month date, usd numeric(12,6), provisional bool`). Remaining budget = `monthlyUsd − Σ usd` for the current UTC month. Projected spend of a task = Σ `budgetUsd` of its model grants. Budget scopes: org (`Org.spec.budget.monthlyUsd`) and project (`Project.spec.budget.monthlyUsd`, optional). |
| Q4 | Quotas: concurrent non-terminal tasks per org (`Org.spec.quotas.concurrentTasks`), per project (`Project.spec.quotas.concurrentTasks`, optional), per agent (`Agent.spec.limits.concurrentTasks`, optional). Check order org → project → agent; the first exceeded scope is reported in `limit`. |
| Q5 | Object storage via the `object_store` crate (S3 backend) in `daimyo-archive`; org bucket name from `Org.spec.storage.bucket`; endpoint/credentials from server config. |
| Q6 | Audit hash: `hash = sha256(prev_hash_hex || canonical_json(record_without_hashes))`, genesis `prev_hash` = 64 zeros; per-org serialization with `pg_advisory_xact_lock(hashtext('audit:' || org))`. |
| Q7 | Metrics via the `prometheus` crate served at `GET /metrics` (unauthenticated, cluster-internal port 9090); traces via OTLP gRPC to `OTEL_EXPORTER_OTLP_ENDPOINT`. |

## Task A — Git and HTTP grants, secret store, revocation sweep

**Owns:** `crates/daimyo-broker/**`, `bins/daimyo-sidecar/**`, additive variants in `daimyo-types::grants` (`IssuedGrant::Git { name, upstream, repo, access, token }`, `IssuedGrant::Http { name, upstream, path_prefixes, credential: Option<GrantCredential> }`), additive CRD fields (`Org.spec.git`), daimyo-store `grants` queries.

- Broker mints `git` and `http` grants from `SecretStore` (Q1, Q2) and records them in `grants_issued` (no external ref).
- `pub async fn sweep(&self, store: &Store) -> Result<SweepReport>` revokes every unrevoked grant whose task is terminal or whose `expires_at` passed; `pub async fn task_sweeper(self: Arc<Self>, store: Store, every: Duration, shutdown)` holds `LockKey::Sweeps` (default every 5 min, §9.3). The sweep also finishes backend resources for terminal tasks whose finish did not complete (engine exposes `Backend` to it via a callback argument `finish: Arc<dyn Fn(&TaskId) -> BoxFuture<()>>`).
- Sidecar: git proxy on 15002 (path filter + receive-pack rule, Basic auth), http proxy on 15004 at `/<grant-name>/…` (path prefix filter, configured header), HTTPS upstreams (add `hyper-rustls` with webpki roots to the sidecar's own manifest).
- **Tests:** git read grant rejects `git-receive-pack` with 403 and allows upload-pack; paths outside `/<repo>.git/` → 403; http grant forwards only matching prefixes; secrets never appear in logs; sweep revokes expired and terminal-task grants exactly once; `OpenBaoKv` against wiremock.

## Task B — Archive and artifacts (`daimyo-archive`)

**Owns:** `crates/daimyo-archive/**`.

```rust
pub struct ObjectStores { pub fn new(cfg: &StorageConfig) -> Self; pub fn for_bucket(&self, bucket: &str) -> Arc<dyn ObjectStore>; }
pub struct TaskArchive { pub fn new(stores: ObjectStores) -> Self;
  pub async fn write(&self, bucket: &str, record: &TaskRecord, events: &[CloudEvent]) -> Result<ArchiveRef>; // §15.1 layout tasks/<project>/<agent>/<yyyy>/<mm>/<task_id>/{task.json,events.jsonl,input.json,result.json}
  pub async fn put_artifact(&self, bucket, task: &TaskKey, name: &str, body: impl Stream<Item=Result<Bytes>>, max: u64) -> Result<ArtifactRef>; // …/<task_id>/artifacts/<name>, ≤ 1 GiB, name ^[A-Za-z0-9._-]{1,128}$
  pub async fn get_artifact(&self, bucket, task: &TaskKey, name: &str) -> Result<BoxStream<Bytes>>; }
pub struct TaskRecord { task row, revision id + content_hash (fingerprint), resolved config bundle, grants issued (no secrets), cost usd, timings, failure_reason }
pub struct AuditExporter { pub async fn export_day(&self, store: &Store, org: &OrgName, day: NaiveDate) -> Result<ExportReport>; } // audit/<yyyy>/<mm>/<dd>.jsonl + chain verification
```
- **Tests (against dev S3 at :9000, unique prefix per test):** archive layout and contents; `task.json` contains no grant token; artifact over the cap is rejected without leaving a partial object; export of a tampered chain reports the first broken record.

## Task C — Audit chain (store)

**Owns:** `crates/daimyo-store/migrations/0003_audit_ledger.sql` (tables `audit`, `ledger`), `daimyo-store::audit`, `daimyo-store::ledger`.

```rust
pub struct AuditRecord { pub org, pub principal: String, pub act: Option<Value>, pub action: String, pub resource: String, pub decision: String /* allow|deny|n/a */, pub policy_ids: Vec<String>, pub request_id: Option<String>, pub detail: Value }
pub async fn audit::append(conn, rec: &AuditRecord) -> Result<AuditRow>;   // Q6, also inserts outbox daimyo.audit.v1
pub async fn audit::list_day(conn, org, day) -> Result<Vec<AuditRow>>;
pub fn audit::verify(rows: &[AuditRow]) -> Result<(), ChainBreak>;
pub async fn ledger::record(conn, row: &LedgerRow) -> Result<()>;          // upsert by task_id
pub async fn ledger::month_total(conn, org, project: Option<&ProjectName>, month: NaiveDate) -> Result<Decimal>;
pub async fn ledger::provisional(conn, older_than: DateTime<Utc>) -> Result<Vec<LedgerRow>>;
```
- **Tests:** chain links across appends; concurrent appends from two connections produce one linear chain; verify detects a modified row; month_total by scope.

## Task D — Engine and API integration, metrics, traces

**Owns:** `crates/daimyo-engine/**`, `crates/daimyo-api/**`, `bins/daimyo-server/**`. Starts after A–C are committed.

- Admission: quotas (Q4) and budget (Q3) per §8.2 steps 5–6 → `rejected` task with reason `limits`/`budget`, Problems `quota-exceeded` (429, `limit`, `retry_after`) / `budget-exceeded` (402, `scope`, `remainingUsd`). Audit every admission decision (allow and deny) and every mutation (task create/cancel, artifact write).
- Completion (§8.4): read final spend for the task's model keys from LiteLLM (`ModelKeys::spend(key_id)` — add to the trait, `GET /key/info?key=`) into `ledger` (provisional if LiteLLM reports none yet; the sweeper reconciles provisional rows older than 5 min), then revoke, finish, archive (`TaskArchive::write`), all idempotent and retried by the sweeper.
- API: `PUT/GET /v1/tasks/{id}/artifacts/{name}` (`artifact::write` only for the task itself or users with `task::read`/owner rule per §7.4; `daimyo.task.artifact.v1` event), `GET /metrics` on the metrics port, OTel tracing: root span per task, `TRACEPARENT` env + A2A request header, server spans per request.
- Server: daily audit export loop (LockKey::Sweeps at 00:15 UTC for the previous day), sweeper loop, storage/secrets/OTel config.
- Metrics exactly §15.4.
- **Tests:** budget overrun rejected with 402 and a `rejected/budget` row; project quota rejection names `project`; ledger row written after a task; archive objects exist after a task (dev S3); artifact round-trip; audit rows for create + deny; `/metrics` exposes every §15.4 metric name.

## Local M2 gate

`scripts/e2e-m2.sh` (extends the M1 kind e2e): deploy a Gitea/`git http-backend` test server in kind, an agent built on the Python SDK that clones and pushes a branch through `DAIMYO_GIT_BASE_URL`, run it → `succeeded`, branch exists upstream, ledger row present (LiteLLM replaced by a wiremock-style fake that reports spend), and a task whose grant budget exceeds the org's monthly remainder is rejected with 402.
