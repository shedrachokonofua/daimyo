# M3 — Sandboxes and Delegation Implementation Plan

> Read the M1 plan's Global constraints and Decisions; they still apply. Each task owns the paths listed.

**Goal (spec §21 M3):** sandbox service, `shell` and `browser` classes, task-owned sandboxes, `calls` delegation. Local gate: an SDK agent creates a `browser` sandbox, runs a Playwright script against a page served in kind, and returns schema-valid findings; a second agent called through `calls` tasks with an `act` chain. Production gate (Siege `attack`) tasks in the aether phase.

**Spec:** §7.3, §7.4 (rule 2), §10, §12.1 (`daimyo.sandbox.v1`), §16, §17.

## Decisions this plan adds

| # | Decision |
|---|---|
| S1 | `SandboxClass` CRD (namespaced, `org-<org>`): `spec.image` (digest), `spec.resources`, `spec.defaultTtl`, `spec.maxTtl`. Classes `shell` and `browser` ship as example manifests; images under `deploy/images/{shell,browser}/Dockerfile`. |
| S2 | Table `sandboxes`: `id` (ULID), `org_id`, `class`, `owner_kind` (`task`\|`principal`), `owner` (task id or principal sub), `state` (`creating`,`ready`,`deleting`,`deleted`,`failed`), `pod`, `expires_at`, `labels jsonb`, timestamps. Task-owned TTL = min(requested, class max, owning task's deadline − now). |
| S3 | Exec uses `kube::api::AttachParams` (`pods/exec`) with stdin when requested; SSE events `stdout`/`stderr` carry base64 chunks only when not valid UTF-8 (`{data, encoding}`); `exit` carries `exitCode`, `timedOut`. Default exec timeout 600 s, max = sandbox remaining TTL. |
| S4 | Files API paths are relative to `/workspace`, normalized, `..` and absolute paths rejected (422). Single-file GET/PUT stream through `cat`/`tee` exec; archive PUT/GET stream `tar -x`/`tar -c`. |
| S5 | Delegation: a `Task` principal creating a task through the API produces a task whose `trigger = {kind: "api", by: <caller sub>}` and whose `act = {sub: <caller sub>, act: <caller act>}`; Cedar checks `calls` (rule 2). Sandbox ownership for task principals is enforced by Cedar rule 2 and by the owner column. |
| S6 | Quota: concurrent non-deleted sandboxes per org vs `Org.spec.quotas.concurrentSandboxes` (default 10) → 429 `quota-exceeded` with `limit: "sandboxes"` and `retry_after`. |

## Task A — `daimyo-sandbox` service

**Owns:** `crates/daimyo-sandbox/**`, `SandboxClass` CRD in `daimyo-types::crd`, migration `0004_sandboxes.sql` + `daimyo-store::sandboxes`, config controller support for `SandboxClass` (mirror to store; `daimyo-config` additive).

```rust
pub struct SandboxService { pub fn new(kube: kube::Client, store: Store, cfg: SandboxConfig) -> Self;
  pub async fn create(&self, principal: &Principal, req: CreateSandbox) -> Result<SandboxView, Problem>;   // idempotent on key
  pub async fn get(&self, principal, id) -> Result<SandboxView, Problem>;
  pub async fn exec(&self, principal, id, req: ExecRequest, stdin: Option<BoxStream<Bytes>>) -> Result<BoxStream<ExecEvent>, Problem>;
  pub async fn read_file / write_file / get_archive / put_archive(...);
  pub async fn delete(&self, principal, id) -> Result<(), Problem>;
  pub async fn delete_owned_by_task(&self, task: &TaskId) -> Result<()>;      // engine calls on every terminal transition
  pub async fn task_reaper(self: Arc<Self>, shutdown);                       // TTL expiry under LockKey::Sweeps
}
```
Pods per §10.1 implementation line: `<org>-tasks`, `runtimeClassName` (config, default `kata`), class image, `sleep infinity`, no SA token, `activeDeadlineSeconds` = TTL, no credentials, labels `daimyo.shdr.ch/{org,sandbox,owner-task}`.
**Tests:** pod manifest snapshot; path normalization; TTL clamping for task owners; quota; Cedar denial for a task using another task's sandbox; kind-backed integration test (feature `kind-tests`) for exec streaming, file round-trip, archive round-trip.

## Task B — API, engine wiring, delegation, SDK clients, images

**Owns:** `crates/daimyo-api/**` (sandbox routes §10.1, MCP not yet), `crates/daimyo-engine/**` (call `delete_owned_by_task` on terminal; propagate `act`), `deploy/images/**`, `sdk/python/daimyo-agent-sdk/**` (sandbox client and agent-call client over `DAIMYO_API_URL`), `bins/daimyoctl/**` (`sandbox create|exec|cp|rm`).
**Tests:** task principal calling an allowed operation creates a child task whose token carries `act`; calling an operation not in `calls` → 403 with `baseline-task-calls`; task-owned sandbox deleted when the task ends; Python SDK sandbox client round-trip against a fake API.

## Local M3 gate

`scripts/e2e-m3.sh`: kind (runc as `kata`), `shell` and `browser` images built and loaded, an example agent `examples/browser-probe` (Python SDK) whose operation `probe` creates a `browser` sandbox, writes a Playwright script, runs it against an nginx page in kind, returns `{findings: [...]}` matching its output schema → `succeeded`; sandbox gone afterwards; a `caller` example agent with `calls: [echo.say]` runs echo and returns its result.
