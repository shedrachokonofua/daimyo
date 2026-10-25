# Standalone Schedules Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Ship an API-managed and GitOps-managed Daimyo `Schedule` resource that independently schedules an existing agent operation, without changing nested Agent/Workflow schedule behavior.

**Architecture:** Kubernetes remains the definition authority and the config controller remains the only writer of mirrored schedule definitions. Standalone rows share the existing agent schedule identity, clock, task admission, pause state and signed trigger; source-aware reconciliation prevents parent resources from deleting them. Managed writes use live CR reads, installation labels, optimistic concurrency and Cedar checks, not direct API writes to the firing table.

**Tech Stack:** Rust workspace, kube-rs CustomResource, PostgreSQL/sqlx, Cedar, Axum/utoipa, clap, Helm, OpenTofu, GitLab CI, remote Coder builds.

**Spec:** `~/projects/orion-wt/p10-integrate/docs/schedules-design.md`, especially "Daimyo: standalone schedules", "Cutover order" and "Verification"; existing semantics in `docs/specs/2026-10-06-daimyo-v1-design.md` section 12.6.

## Global Constraints

- "Nested `AgentSpec.schedules` keep working."
- "`input` is plain JSON, not CEL: callers pass data. The fired task's input is `input` merged with `scheduledAt`." This applies to the new resource, not legacy nested CEL expressions. The engine-generated `scheduledAt` wins over a caller-supplied key.
- "A standalone schedule is stored as `kind = agent`, `owner = <target agent>`"; `source = 'resource'` distinguishes it from nested `source = 'spec'`. Never introduce `kind = 'schedule'` or a new principal format.
- Trigger remains `{kind: 'schedule', by: 'service:schedule:<org>/agent/<agent>/<name>'}` in the signed task token. No task-token format change.
- "GitOps resources stay read-only to the API." Labels are exactly `daimyo.shdr.ch/managed-by=api` and `daimyo.shdr.ch/instance=<installation>`.
- "A name used by both sources is rejected (`409` from the API, `Ready=False` on a CR)." The collision key is the existing `(org_id, kind, owner, name)`; Schedule CR names additionally have Kubernetes namespace-wide uniqueness.
- "A schedule whose target agent or operation disappears goes `Ready=False` and does not fire; it is not deleted."
- Public routes: `PUT|PATCH|DELETE /v1/orgs/{org}/projects/{project}/schedules/{name}`. PUT body: `{target:{agent:string,operation:string,endpoint?:string},cron:string,timezone?:string,input?:object,overlap?:'skip'|'allow',jitter?:string}`; PATCH is RFC 7396 merge of the live spec. PUT/PATCH return a `ScheduleDoc`, not an Agent view or CR wrapper. Existing org-wide list and action routes/body remain unchanged.
- Orion naming is `orion-<id>`, where id is a lowercase ULID. Do not reserve this prefix in Daimyo.
- This plan has no Orion code changes or dependency on the later Orion chart/registry plans. The smoke uses an already deployed agent.
- Work in `~/projects/daimyo-wt/standalone-schedules`, branch `standalone-schedules`, based on `809dd61`. Read the repository's current instructions before execution; do not overwrite pre-existing edits.
- No Rust builds/tests on the Mac. Every Rust command below runs through `scripts/remote.sh` with `DAIMYO_REMOTE_DIR=daimyo-standalone-schedules`, then `scripts/cargo.sh` for compilation. `scripts/remote.sh:10-17` otherwise overwrites the shared default remote mirror; `scripts/cargo.sh:30-40` isolates target directories and limits concurrent builds.
- After generating remote artifacts, pull them back before another `remote.sh` call: its rsync uses `--delete` and is one-way. Do not concurrently use the same remote mirror.
- Aether commands run inside `nix develop --command`, use `bash -c` rather than a login shell, preserve all unrelated hunks, never force-unlock state, and keep aether commits local. Read `~/projects/aether/AGENTS.md` and `CLAUDE.md` before touching it.
- Only execute deployment after implementation tests, the release pipeline and isolated gate pass. Do not create standalone resources until every old server replica has left the rollout: old `replace_owner`/agent-delete code is not resource-aware.

---

## Verified Starting Points

These references were checked in this worktree; earlier fact maps are not authoritative.

- Existing `ScheduleSpec` is the **nested** CEL type (`crates/daimyo-types/src/crd.rs:877`). Keep that name and serialization unchanged; the new CR's Rust spec is `ScheduleResourceSpec`.
- `validate_agent_schedules` ultimately uses the cron/timezone/DNS-label/jitter checks in `crates/daimyo-config/src/schedules.rs:54`; jitter is bounded to one hour. Static resource input must not enter the nested CEL compiler.
- Store `replace_owner` currently deletes and overwrites rows without source discrimination (`crates/daimyo-store/src/schedules.rs:84`); mirror deletion has its own SQL (`crates/daimyo-store/src/mirror.rs:99`). Both paths must change.
- Exact task-start permission is `Action::AgentInvoke`, Cedar **`agent::invoke`**, on `Resource::Operation { org: OrgName, project: ProjectName, agent: AgentName, operation: OperationName }`, using `caller_context` (`crates/daimyo-engine/src/admission.rs:145-160`). There is no `task::create` check to reuse.
- Contrary to the stale fact map, `Resource::Schedule` does not yet exist: existing schedule actions target `Resource::Agent`/`Workflow` (`crates/daimyo-api/src/routes/schedules.rs:563`). Adding the Schedule entity and migrating these route decisions is required for policies restricted to names such as `orion-*`.
- Managed primitives are `ManagedCrStore`, `write_lock`, `owned`, `document`, `admit`, and `merge` in `crates/daimyo-api/src/routes/managed.rs:38`, `:252`, `:286`, `:297`, `:306`. Atomic creation and resourceVersion/UID checks prevent adoption races (`:128`).
- `ScheduleDoc` already has `project` (`crates/daimyo-api/src/routes/schedules.rs:40`); add `source` and `target`, preserve project.
- Controller extension points are `Mirrored`, `watch_kind`, `remove_deleted`, and `resync_deleted` (`crates/daimyo-config/src/controller.rs:1418`, `:1786`). The watcher filters the installation label; API-managed and GitOps schedules must both participate.
- Canonical lightweight CRD generator **prints** YAML: `crates/daimyo-types/examples/crds.rs:17`. It does not write chart files. Keep its kind list and `bins/daimyo-server/src/wiring.rs::crds_yaml` synchronized.
- After merging main, migrations `0047_session_pod_revision.sql` and `0048_agent_labels.sql` precede this feature's `0049_standalone_schedules.sql`.
- Aether reads the chart from the ordinary sibling `~/projects/daimyo`, not this worktree (`tofu/home/kubernetes/daimyo.tf:26`). Agent CRDs are separately applied by `kubectl_manifest.daimyo_agent_crd` (`:467`); add the Schedule equivalent and Helm dependency. The image pin is `local.daimyo_server_tag` (`:113`), a digest, not a mutable tag.

## File Structure

| Files | Responsibility |
| --- | --- |
| `crates/daimyo-types/src/crd.rs` | `ScheduleTargetSpec`, `ScheduleResourceSpec`, generated `Schedule` CR, existing `Status` |
| `crates/daimyo-types/examples/crds.rs`, `bins/daimyo-server/src/wiring.rs` | Enumerate the new CRD |
| `crates/daimyo-types/tests/crd_pruning.rs`, `deploy/helm/daimyo/crds/daimyo-schedules.yaml` | Structural schema and generated manifest |
| `crates/daimyo-config/src/schedules.rs`, `src/lib.rs` | Shared resource validation/conversion, re-export |
| `crates/daimyo-store/migrations/0049_standalone_schedules.sql`, `src/schedules.rs`, `src/error.rs`, `src/mirror.rs`, `.sqlx/` | Source-safe definition storage, target JSON, resource identity, readiness, cleanup, query metadata |
| `crates/daimyo-config/src/controller.rs`, new `src/schedule_resource.rs`, `tests/mirror.rs`, `tests/compile.rs` | Focused resource reconciliation, watchers, status and dependency refresh |
| `crates/daimyo-authz/src/{action,resource,entities,tests}.rs`, `schema.cedarschema`, `baseline.cedar` | Schedule entity/actions and scoped policy tests |
| `crates/daimyo-engine/src/admission.rs` | Side-effect-free reuse of task invocation authorization |
| `crates/daimyo-api/src/routes/{managed,schedules,mod,openapi}.rs`, `crates/daimyo-api/tests/api.rs` | Managed routes, source-aware list/actions and tests |
| `crates/daimyo-workflow/src/{schedule,lib}.rs`, `tests/schedules.rs` | Shared resource input merge, source-aware loop and behavior tests |
| `bins/daimyoctl/src/{lib,commands}.rs`, `tests/cli.rs` | PUT/PATCH/DELETE commands and richer display |
| `deploy/helm/daimyo/templates/rbac.yaml`, `deploy/helm/rbac-test.sh`, `scripts/e2e-aether.sh` | Schedule CR access and isolated end-to-end gate |
| `docs/specs/2026-10-06-daimyo-v1-design.md`, `docs/ops/upgrades.md` | Public resource semantics, policy migration and release/rollback procedure |
| `~/projects/aether/tofu/home/kubernetes/daimyo.tf` | Separate Schedule CRD application, release image digest and Helm dependency |

Do not split existing files wholesale. The focused `schedule_resource.rs` prevents adding another large reconciler body to the already large controller. Router registration is in `routes/mod.rs`; OpenAPI registration is in `routes/openapi.rs::ApiDoc`; preserve their existing conventions.

## Remote Command Conventions

Run the following from the Daimyo worktree at the start of the first implementation task:

```bash
export DAIMYO_REMOTE_DIR=daimyo-standalone-schedules
scripts/remote.sh scripts/dev-native.sh status
scripts/remote.sh sh -c 'eval "$(scripts/dev-native.sh env)"; test -n "$DAIMYO_TEST_DATABASE_URL"; test -n "$DAIMYO_TEST_NATS_URL"'
```

If services are absent, use the established `scripts/dev-native.sh up` in the existing workspace service mode; do not replace shared services or run `down`/`dev:reset`. The remote flake dev shell sources service environment; explicit `eval` is used in database commands below. This is distinct from running `task dev:up` with Docker on the Mac.

## Task 1: Define and Validate the Standalone Resource

**Files:**
- Modify: `crates/daimyo-types/src/crd.rs`, `examples/crds.rs`, `tests/crd_pruning.rs`.
- Modify: `crates/daimyo-config/src/schedules.rs`, `src/lib.rs`, `bins/daimyo-server/src/wiring.rs`.
- Create: `deploy/helm/daimyo/crds/daimyo-schedules.yaml`.

**Interfaces:**
- Consumes: existing `ScheduleSpec`, `ScheduleOverlap`, `Status`, `Duration`, `ProjectName`, `AgentName`, `OperationName`, `validate_agent_schedules(&[ScheduleSpec], bool)`.
- Produces: `ScheduleTargetSpec { agent: AgentName, operation: OperationName, endpoint: Option<String> }`; `ScheduleResourceSpec { project: ProjectName, target: ScheduleTargetSpec, cron: String, timezone: Option<String>, input: Option<serde_json::Map<String, serde_json::Value>>, overlap: ScheduleOverlap, jitter: Option<Duration> }`; kube-generated `Schedule`.
- Produces: `validate_schedule_resource(name: &str, spec: &ScheduleResourceSpec) -> Vec<Condition>`, re-exported from `daimyo_config`.

- [ ] **Step 1: Add failing serialization/schema tests.** In the existing type tests deserialize this real CR, round-trip it, and assert scalar/array `input` are rejected; inspect the generated schema to prove `input` is an object whose arbitrary nested JSON is preserved.

```rust
let document = serde_json::json!({
    "apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": "Schedule",
    "metadata": {"name": "hourly", "namespace": "org-personal"},
    "spec": {"project": "personal", "target": {"agent": "echo", "operation": "say"},
             "cron": "0 * * * *", "input": {"message": "hello", "nested": {"a": [1, true]}}}
});
let schedule: Schedule = serde_json::from_value(document.clone()).unwrap();
assert_eq!(serde_json::to_value(&schedule).unwrap()["spec"]["input"], document["spec"]["input"]);
for bad in [serde_json::json!([]), serde_json::json!("CEL is not accepted"), serde_json::json!(1)] {
    let mut invalid = document.clone();
    invalid["spec"]["input"] = bad;
    assert!(serde_json::from_value::<Schedule>(invalid).is_err());
}
```

- [ ] **Step 2: Run the failing tests.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-types --test crd_pruning`; expect unresolved new CR/type before implementation.
- [ ] **Step 3: Add the actual CR types beside the nested type.** Derive Clone/Debug/PartialEq/Serialize/Deserialize/JsonSchema, and `CustomResource` on the spec; reuse the exact optional/default field attributes of existing CRs. Use the following resource declaration, not a rename of nested `ScheduleSpec`:

```rust
#[derive(CustomResource, Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[kube(group = "daimyo.shdr.ch", version = "v1alpha1", kind = "Schedule",
       namespaced = true, status = "Status", shortname = "dschedule")]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScheduleResourceSpec {
    pub project: ProjectName,
    pub target: ScheduleTargetSpec,
    pub cron: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<serde_json::Map<String, serde_json::Value>>,
    #[serde(default, skip_serializing_if = "ScheduleOverlap::is_skip")]
    pub overlap: ScheduleOverlap,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jitter: Option<Duration>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ScheduleTargetSpec {
    pub agent: AgentName,
    pub operation: OperationName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}
```

Use structural object schema with `x-kubernetes-preserve-unknown-fields` where existing CRD schema normalization requires it; the pruning test must preserve nested arrays/maps in `input`, not merely accept the top-level field. Explicit `input:null` means omitted/default empty object, consistent with RFC 7396 removal; non-null values must be objects.

- [ ] **Step 4: Reuse existing schedule validation without compiling static JSON as CEL.** Convert to a one-element nested validation spec with `input: None`; validate endpoint as a DNS label when present, and reject empty target identifiers through their existing ID types.

```rust
pub fn validate_schedule_resource(name: &str, spec: &ScheduleResourceSpec) -> Vec<Condition> {
    let nested = ScheduleSpec {
        name: name.to_owned(), cron: spec.cron.clone(), timezone: spec.timezone.clone(),
        input: None, operation: Some(spec.target.operation.clone()),
        endpoint: spec.target.endpoint.clone(), overlap: spec.overlap, jitter: spec.jitter,
    };
    let mut result = conditions(&[nested], true);
    if spec.target.endpoint.as_deref().is_some_and(|endpoint| !is_dns_label(endpoint)) {
        result.push(Condition::new("Ready", "False", SCHEDULE_INVALID,
            "target.endpoint is not a DNS label"));
    }
    result
}
```

Test `* * * * *`, `America/Toronto`, omitted UTC, invalid cron/timezone, duplicate nested names remaining rejected, and jitter `3600s` accepted / `3601s` rejected. Static input containing an invalid CEL expression as a string value is accepted.

- [ ] **Step 5: Add `Schedule::crd()` to both enumerators and generate only the new chart manifest.**

```bash
scripts/remote.sh scripts/cargo.sh run -q -p daimyo-types --example crds > /tmp/daimyo-standalone-crds.yaml
nix develop ~/projects/aether --command yq 'select(.metadata.name == "schedules.daimyo.shdr.ch")' /tmp/daimyo-standalone-crds.yaml > deploy/helm/daimyo/crds/daimyo-schedules.yaml
scripts/remote.sh scripts/cargo.sh test -p daimyo-types --test crd_pruning
scripts/remote.sh scripts/cargo.sh test -p daimyo-config schedules
```

Expected: structural-schema/pruning and validation tests pass. Do not commit a combined `daimyo-all.yaml`.
- [ ] **Step 6: Commit only these files.** `git add crates/daimyo-types crates/daimyo-config/src/schedules.rs crates/daimyo-config/src/lib.rs bins/daimyo-server/src/wiring.rs deploy/helm/daimyo/crds/daimyo-schedules.yaml && git commit -m "feat: define standalone Schedule CRD and validation"`.

## Task 2: Make Schedule Storage Source-Safe and Retargetable

**Files:**
- Create: `crates/daimyo-store/migrations/0049_standalone_schedules.sql`.
- Modify: `crates/daimyo-store/src/{schedules,error,mirror}.rs`, `.sqlx/`.
- Test: add store-behavior cases to `crates/daimyo-workflow/tests/schedules.rs`, reusing its `fresh_store()` database helper.

**Interfaces:**
- Consumes: `ScheduleResourceSpec`, existing `NewSchedule`, existing transactions (`&mut PgConnection`).
- Produces: `ScheduleRow` gains `source: String`, `input_json: Option<serde_json::Value>`, `resource_uid: Option<String>`, `target_ready: bool`; existing `owner`, `operation`, `endpoint`, `project` remain the canonical target columns, rather than duplicated target state.
- Produces: `ResourceSchedule { uid: String, project: String, agent: String, entry: NewSchedule, input: serde_json::Value, target_ready: bool }` and `upsert_resource(conn: &mut PgConnection, org_id: &str, resource: &ResourceSchedule) -> daimyo_store::Result<()>`.
- Produces: `delete_resource(conn: &mut PgConnection, org_id: &str, name: &str, uid: Option<&str>) -> daimyo_store::Result<()>`; `set_target_ready(conn: &mut PgConnection, org_id: &str, name: &str, uid: &str, ready: bool) -> daimyo_store::Result<()>`; `StoreError::ScheduleConflict { name: String }`.
- Preserves: all existing schedule query/mutation signatures and principal keys.

- [ ] **Step 1: Add a failing real-database preservation test.** Construct a `ResourceSchedule` using the existing `NewSchedule` fields from `seed_schedules` (`crates/daimyo-api/tests/api.rs:3446`) and insert a resource named `external` targeting `echo.say`. Then exercise actual store queries:

```rust
let fixture = fresh_store().await;
let mut tx = fixture.store.engine_tx().await.unwrap();
let next = Utc::now() + chrono::Duration::hours(1);
let resource = daimyo_store::schedules::ResourceSchedule {
    uid: "uid-one".into(), project: "core".into(), agent: "echo".into(),
    entry: NewSchedule { name: "external".into(), cron: "0 * * * *".into(), timezone: "UTC".into(),
        input: None, operation: Some("say".into()), endpoint: None, overlap: "skip".into(),
        jitter_secs: 0, next_fire_at: next },
    input: serde_json::json!({"message": "persist"}), target_ready: true,
};
schedules::upsert_resource(&mut tx, ORG, &resource).await.unwrap();
schedules::replace_owner(&mut tx, ORG, KIND_AGENT, "echo", "core", &[]).await.unwrap();
let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "external").await.unwrap().unwrap();
assert_eq!(row.source, "resource");
assert_eq!(row.input_json, Some(serde_json::json!({"message": "persist"})));
schedules::delete_owner(&mut tx, ORG, KIND_AGENT, "echo").await.unwrap();
assert!(schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "external").await.unwrap().is_some());
tx.commit().await.unwrap();
```

- [ ] **Step 2: Run the test red.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-workflow --test schedules resource_rows`; expect missing resource storage interfaces.
- [ ] **Step 3: Add the additive migration.** Keep the old CEL `input TEXT`, existing operation/endpoint columns and primary key intact so old replicas remain schema-compatible during migration. The new JSON input is separate and is never CEL.

```sql
ALTER TABLE schedules
    ADD COLUMN source TEXT NOT NULL DEFAULT 'spec'
        CHECK (source IN ('spec', 'resource')),
    ADD COLUMN input_json JSONB,
    ADD COLUMN resource_uid TEXT,
    ADD COLUMN target_ready BOOLEAN NOT NULL DEFAULT TRUE;
ALTER TABLE schedules ADD CONSTRAINT schedules_resource_shape CHECK (
    (source = 'spec' AND resource_uid IS NULL AND input_json IS NULL)
    OR
    (source = 'resource' AND kind = 'agent' AND resource_uid IS NOT NULL
     AND operation IS NOT NULL AND input IS NULL
     AND input_json IS NOT NULL AND jsonb_typeof(input_json) = 'object')
);
CREATE UNIQUE INDEX schedules_resource_name
    ON schedules (org_id, name) WHERE source = 'resource';
```

Org RLS, existing grants and work-notification triggers remain on the same table. No FK from standalone rows to an Agent: deleting a target must not cascade-delete a schedule.

- [ ] **Step 4: Implement source-separated writes and collision detection.** Acquire this same transaction lock at the start of `replace_owner`, `delete_owner`, `upsert_resource`, and resource deletion. Every caller must hold an actual transaction, as existing controller/store callers already do; do not use a pool's single implicit statement transaction.

```rust
sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext('schedule-config'))")
    .bind(org_id).execute(&mut *conn).await?;
```

Change `replace_owner` DELETE to `AND source = 'spec'`; before changing any rows reject incoming names intersecting resource rows for that owner. Change its UPSERT to update only `WHERE schedules.source = 'spec'`, checking `rows_affected() == 1`; otherwise return `ScheduleConflict`. Add `source='spec'` to `delete_owner` and both direct parent-deletion queries in `mirror.rs`. On agent deletion set retained resource rows `target_ready=false` in the same transaction before deleting the agent; do not alter `paused`.

For `upsert_resource`, lock the old resource row by `(org_id,name,source='resource')`, reject another project or different UID unless the caller has first established the old CR is gone, and reject a spec row at the destination primary key. Update owner/operation/endpoint/JSON atomically. Preserve pause/history and `next_fire_at` on unchanged cron/timezone/jitter; recompute next fire only for cadence changes or recovery from an unavailable target. Primary-key update handles retarget without a window containing both old and new definitions. On a conflict roll back the transaction; never partially delete nested rows.

Use these source conditions for resync:

```sql
SELECT org_id, name FROM schedules WHERE source = 'resource';
DELETE FROM schedules
WHERE org_id = $1 AND source = 'resource' AND name = $2
  AND ($3::text IS NULL OR resource_uid = $3);
```

Add `MirroredKind::Schedule`; its list/delete branches use the above source filter, **not** `kind='schedule'`. Event deletes pass the observed UID. A full completed relist may delete by name only after confirming absence; a stale deletion event must not remove a recreated CR's row.

- [ ] **Step 5: Thread new fields through every `ScheduleRow` SELECT/constructor and due query.** `claim_due_excluding` and earliest-next-fire queries exclude `NOT target_ready` resources, avoiding a busy loop. Resource records missing targets remain listable. Add collision-both-directions, empty replace, parent deletion, unchanged cadence preservation, cadence update, atomic retarget, stale UID delete, concurrent spec/resource insertion and migration-backfill tests. Assertions inspect durable rows/state, not SQL text.
- [ ] **Step 6: Apply migration to a dedicated remote query-metadata DB and regenerate cache.**

```bash
scripts/remote.sh sh -c 'eval "$(scripts/dev-native.sh env)"; export DATABASE_URL="${DAIMYO_TEST_DATABASE_URL%/*}/daimyo_standalone_prepare"; cargo sqlx database create; cargo sqlx migrate run --source crates/daimyo-store/migrations; scripts/cargo.sh sqlx prepare --workspace -- --all-targets'
rsync -a daimyo-dev:daimyo-standalone-schedules/.sqlx/ .sqlx/
scripts/remote.sh scripts/cargo.sh test -p daimyo-workflow --test schedules resource_rows
scripts/remote.sh scripts/cargo.sh test -p daimyo-store
```

Create the dedicated database once; subsequent refreshes run migrate/prepare without another create. Do not migrate or reset another worker's database. Expected: old rows read as `spec`, preservation/collision tests pass, offline SQL cache covers all modified queries.
- [ ] **Step 7: Commit.** `git add crates/daimyo-store crates/daimyo-workflow/tests/schedules.rs .sqlx && git commit -m "feat: isolate standalone schedule rows from spec reconciliation"`.

## Task 3: Mirror Schedule CRs and Maintain Target Readiness

**Files:**
- Create: `crates/daimyo-config/src/schedule_resource.rs`.
- Modify: `crates/daimyo-config/src/{controller,lib}.rs`, `crates/daimyo-config/tests/mirror.rs`, `crates/daimyo-config/tests/compile.rs`.
- Modify: `deploy/helm/daimyo/templates/rbac.yaml`, `deploy/helm/rbac-test.sh`.

**Interfaces:**
- Consumes: `Schedule`, `validate_schedule_resource`, `ResourceSchedule`, resource store methods from Task 2, `MirroredKind::Schedule`, `Status`, `ControllerError`.
- Produces: `pub async fn reconcile_schedule(store: &Store, org: &OrgName, schedule: &Schedule, now: chrono::DateTime<chrono::Utc>) -> Result<Vec<Condition>, ControllerError>`; implement in the focused module and re-export from `daimyo_config` for controller integration tests.
- Produces: Schedule watcher apply/delete/relist/status handling and target-dependency refresh. Ready reasons: `ScheduleInvalid`, `ScheduleConflict`, `TargetNotFound`, `TargetNotReady`; healthy reason follows the existing ready-condition convention.

- [ ] **Step 1: Add a failing controller scenario using the existing real database/controller harness.** Apply a Schedule CR targeting a real fixture agent operation; assert its mirrored row has `kind=agent`, `owner=<agent>`, `source=resource`. Remove the agent, reconcile dependencies and assert the Schedule CR survives, its Ready condition is False, and its row is retained with `target_ready=false`. Recreate the target and assert recovery without editing the Schedule. The essential state assertions are:

```rust
assert_eq!(row.source, "resource");
assert!(!row.target_ready);
assert_eq!(condition.r#type, "Ready");
assert_eq!(condition.status, "False");
assert_eq!(condition.reason, "TargetNotFound");
```

Use the existing `Condition` field names as declared in `crd.rs` when adding assertions; do not introduce a parallel status DTO. Also cover removal of only the operation, endpoint moving to a revision without it, a target in the wrong project, and an unhealthy target revision.
- [ ] **Step 2: Run red.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-config schedule_resource`; expect the new scenarios to fail before watcher registration.
- [ ] **Step 3: Implement the focused reconciler.** Validate first. Resolve target within the Schedule's org and project, endpoint default `stable`, from the same endpoint/revision resolution primitives used by task admission; inspect the **resolved revision's** operation list, not just the latest Agent CR. Mirror using `ResourceSchedule` with static input default `{}`. Retain an unavailable definition with `target_ready=false`; validation/collision failures must disable an already mirrored previous definition so an invalid CR update never keeps executing stale work. Do not delete a colliding nested definition to make room.

```rust
let input = serde_json::Value::Object(schedule.spec.input.clone().unwrap_or_default());
let entry = NewSchedule {
    name: schedule.metadata.name.clone().expect("watched resource has a name"),
    cron: schedule.spec.cron.clone(),
    timezone: schedule.spec.timezone.clone().unwrap_or_else(|| "UTC".into()),
    input: None,
    operation: Some(schedule.spec.target.operation.to_string()),
    endpoint: schedule.spec.target.endpoint.clone(),
    overlap: match schedule.spec.overlap { ScheduleOverlap::Skip => "skip", ScheduleOverlap::Allow => "allow" }.into(),
    jitter_secs: schedule.spec.jitter.map_or(0, |value| value.as_secs() as i32),
    next_fire_at: daimyo_cron::Schedule::parse(&schedule.spec.cron,
        schedule.spec.timezone.as_deref().unwrap_or("UTC"))?.next_after(now),
};
```

Map parse failures into existing controller error/Ready handling rather than assuming `CronError` automatically converts to `ControllerError`; validation must return before this conversion for invalid specs. Acquire the definition transaction lock and re-read the authoritative target inside the same transaction before enabling the row. Return typed collision conditions instead of treating them as infrastructure retry failures.

- [ ] **Step 4: Register the new watcher in the existing controller JoinSet.** Implement `Mirrored for Schedule`, use existing namespace/instance filtering and status patching, preserve observedGeneration and condition transition times. Extend apply/delete/relist tests. Handle a delete event by UID and a completed InitDone relist by absence, including missed deletion while controller was stopped. Both API and GitOps CRs with this installation's label reconcile; another installation's label does not.

```rust
impl Mirrored for Schedule {
    const KIND: MirroredKind = MirroredKind::Schedule;
    fn current_status(&self) -> Option<&Status> { self.status.as_ref() }
}
```

On Agent apply/delete and endpoint/revision readiness changes, enqueue affected Schedule CRs in that org; extend the existing periodic reconciliation/recheck path as a backstop for status transitions that do not change spec generation. Do not depend solely on Schedule generation changes. Re-read the live Schedule before a delayed reconciliation/status write so an old target event cannot resurrect a deleted/recreated resource. A failed target resolution is a condition, a database outage remains a retryable controller error.

- [ ] **Step 5: Extend RBAC in the existing chart resource rules.** The controller/API installation needs `get,list,watch,create,update,patch,delete` on `schedules`, and `get,patch,update` on `schedules/status`, alongside existing Agent/Project rules. Add schema/status RBAC chart assertions, then run:

```bash
scripts/remote.sh scripts/cargo.sh test -p daimyo-config schedule_resource
scripts/remote.sh scripts/cargo.sh test -p daimyo-config
nix develop ~/projects/aether --command bash deploy/helm/rbac-test.sh
```

Expected: disappearance/recovery, source collision, deletion/relist and installation isolation pass; invalid updates never keep firing an older resource spec.
- [ ] **Step 6: Commit.** `git add crates/daimyo-config deploy/helm/daimyo/templates && git commit -m "feat: reconcile standalone schedules and target readiness"`.

## Task 4: Add Schedule Authorization and Reuse Invocation Checks

**Files:**
- Modify: `crates/daimyo-authz/src/{action,resource,entities,tests}.rs`, `schema.cedarschema`, `baseline.cedar`.
- Modify: `crates/daimyo-engine/src/admission.rs`.
- Test: existing authz tests and `crates/daimyo-api/tests/api.rs` policy scenarios.

**Interfaces:**
- Consumes: existing `Action::AgentInvoke` / `agent::invoke`; `Resource::Operation {org:OrgName,project:ProjectName,agent:AgentName,operation:OperationName}`; `caller_context(&mut PgConnection, &Principal) -> AuthzContext`.
- Produces: `Action::{ScheduleCreate,ScheduleUpdate,ScheduleDelete}` with strings `schedule::create`, `schedule::update`, `schedule::delete`.
- Produces: `Resource::Schedule { org: OrgName, project: ProjectName, kind: String, owner: String, name: String }`; Cedar Schedule attributes `name`, `org`, `project`, `kind`, `owner` (all String), parent Project.
- Produces: `Admission::authorize_operation(&self, principal: &Principal, org: &OrgName, project: &ProjectName, agent: &AgentName, operation: &OperationName) -> Result<(), Problem>`; **authorization only**, never starts a task, claims idempotency, consumes budget or creates a rejected task.

- [ ] **Step 1: Add failing policy tests for restricted names and target operation permissions.** A service permitted schedule mutations on names `orion-*` in `personal` may mutate `orion-test`, cannot mutate `other-test`, cannot cross projects/orgs, and cannot create or retarget to an operation without `agent::invoke`. The policy shape P2 will consume is:

```cedar
permit(principal, action in [Action::"schedule::create", Action::"schedule::update",
    Action::"schedule::delete", Action::"schedule::read", Action::"schedule::pause",
    Action::"schedule::resume", Action::"schedule::run"], resource is Schedule)
when { resource.org == "personal" && resource.project == "personal" && resource.name like "orion-*" };
permit(principal, action == Action::"agent::invoke", resource is Operation)
when { resource.org == "personal" && resource.call == "orion-runner.run" };
```

In tests bind the permit to a single fixture Service principal, not all principals as this illustrative condition fragment does. Also test a workload principal missing its `calls` entry: a default empty context must not accidentally authorize it.
- [ ] **Step 2: Run red.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-authz schedule`; expect missing actions/entity.
- [ ] **Step 3: Add action mappings, schema applicability, entities and display paths.** Serialize the Schedule entity ID unambiguously from org/kind/owner/name, while attribute `name` is only the schedule name. Its Project parent and org/project attributes must be populated so Cedar has everything needed for restricted service policies. Apply **all seven** schedule actions to Schedule resources; do not retain an Agent-only action schema. Preserve existing schedule service-principal grants for `agent::invoke` on their own target operation, and org admin/project-group behavior through Project ancestry. Do not grant service accounts new global schedule/agent privileges.

```cedar
entity Schedule in [Project] = {
  "name": String, "org": String, "project": String,
  "kind": String, "owner": String
};
```

- [ ] **Step 4: Expose the existing invocation authorization safely.** The body uses the same authorizer, caller-context loading, action, operation resource and denial formatting as task admission:

```rust
pub async fn authorize_operation(
    &self, principal: &Principal, org: &OrgName, project: &ProjectName,
    agent: &AgentName, operation: &OperationName,
) -> Result<(), Problem> {
    let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
    let caller = caller_context(&mut tx, principal).await;
    let decision = authorize(&self.deps, principal, Action::AgentInvoke,
        Resource::Operation { org: org.clone(), project: project.clone(),
            agent: agent.clone(), operation: operation.clone() }, &caller, None).await?;
    if decision.allowed { Ok(()) }
    else { Err(denied_invocation(principal, &caller, agent, operation, decision)) }
}
```

Keep create_task's existing transaction/context behavior intact; share the decision-building helper if extracting it avoids duplicated authorization semantics, without making create_task open another transaction. This method intentionally does not validate runtime input against the target schema: Schedule accepts arbitrary object data and injects `scheduledAt` at fire time, when normal task admission validates it.
- [ ] **Step 5: Run green.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-authz && scripts/remote.sh scripts/cargo.sh test -p daimyo-engine`; assert denied schedule authoring creates no task/budget/idempotency records and logs authorization decisions through normal audit.
- [ ] **Step 6: Commit.** `git add crates/daimyo-authz crates/daimyo-engine/src/admission.rs && git commit -m "feat: authorize named schedules and target invocation"`.

## Task 5: Implement Managed Schedule Routes and Rich Schedule Documents

**Files:**
- Modify: `crates/daimyo-api/src/routes/{managed,schedules,mod,openapi}.rs`, `crates/daimyo-api/tests/api.rs`.

**Interfaces:**
- Consumes: Task 1 resource types, Task 4 actions/entity and `Admission::authorize_operation`, managed helpers and `ManagedCrStore`.
- Produces: `write_schedule(state: &ApiState, principal: &Principal, org: OrgName, project: ProjectName, name: String, spec: Value, patch: bool) -> Result<ScheduleDoc, Problem>` and `delete_schedule(state: &ApiState, principal: &Principal, org: OrgName, project: ProjectName, name: String) -> Result<(), Problem>` in `managed.rs`.
- Produces: `ScheduleDoc.source: String`, `ScheduleDoc.target: Option<ScheduleTargetSpec>`; target serialized as `{agent,operation,endpoint?}` for agent schedules, absent for workflow schedules; existing `project` stays required.
- Produces: PUT/PATCH return `202 Accepted` with `ScheduleDoc`, DELETE returns `204 No Content`. CR persistence is synchronous; list convergence is controller-driven, as for managed Agents.

- [ ] **Step 1: Add a failing managed API validation/adoption test using existing `Fixture`, `ManagedFixture`, `request` and `json_body` from `tests/api.rs`.** This assertion checks a meaningful public validation outcome, not a forwarded-body echo:

```rust
#[tokio::test]
async fn standalone_schedule_rejects_nonobject_input_without_creating_a_resource() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = format!("/v1/orgs/{ORG}/projects/{PROJECT}/schedules/hourly");
    let response = fixture.call(request("PUT", &path, Some(&token), Some(json!({
        "target": {"agent": AGENT, "operation": OPERATION}, "cron": "0 * * * *", "input": []
    })))).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(managed.object("Schedule", "hourly").is_none());
}
```

Also add GitOps ownership conflict, another-instance ownership conflict, route project mismatch, existing-name collision, malformed cron/timezone/jitter and unauthorized target cases.
- [ ] **Step 2: Run red.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-api --test api standalone_schedule`; expect route not found before implementation.
- [ ] **Step 3: Implement PUT/PATCH using live CR definitions.** Read org config namespace, validate it, inspect live Schedule by name, choose create/update action, authorize against its target-derived Schedule entity, acquire existing project write lock, re-read and reject existence/resourceVersion change, require `owned()` for updates, reject a different project, merge PATCH into **live CR spec**, inject/validate route project, validate against `Schedule::crd()` and typed resource validation. Unknown fields are rejected. `PATCH` missing resource is 404; PUT replaces omitted optional fields.

```rust
let target_changed = previous.as_ref().is_none_or(|old| old["spec"]["target"] != spec["target"]);
if target_changed {
    state.admission().authorize_operation(principal, &org, &project,
        &typed.target.agent, &typed.target.operation).await?;
}
let object = document(store, namespace, "Schedule", &name, serde_json::to_value(&typed)
    .map_err(|error| invalid(error.to_string()))?);
let applied = store.apply(namespace, "Schedule", &name, object, previous.as_ref()).await?;
```

Do the target-change calculation **after merge/typing**, normalizing absent endpoint to `stable`, and compare with the current live object read under the lock. Creating and changing agent/operation/endpoint requires `agent::invoke`; cadence-only edits do not. On retarget require schedule-update admission on **both** the old and candidate Schedule entities because entity owner changes; a policy on the old owner must not move into a new forbidden owner. DELETE authorizes against the live old target, not body input.

Before applying, reject collisions in the store **and** target Agent's live nested `schedules` (a newly submitted Agent may not yet be mirrored). Check target Agent project and the selected resolved operation without creating a task. API writers share the project lock with managed Agent updates. External GitOps writes cannot join the SQL lock: if a GitOps race happens after admission, the controller marks the losing resource Ready=False rather than overwriting either source. Normal already-existing collisions return 409 synchronously.

Never let a pending controller overwrite a newer runtime pause state. Build accepted ScheduleDoc from the applied CR's definition and matching UID's current runtime state; for a never-mirrored CR default to `paused=false`, compute next fire with the cron helper, and omit absent history. Do not await the controller while holding the project lock or return an old definition pretending it is the new one.

- [ ] **Step 4: Implement DELETE and register routes/OpenAPI.** Use live object, `owned`, project equality, UID/resourceVersion delete preconditions and `Action::ScheduleDelete`; missing is 404. Kubernetes deletion drives store removal; do not remove the row in the API. Register exact project-scoped paths, JSON problem responses, spec DTO/schema and source/target fields. Preserve body size and content-type rejection conventions of managed routes.

```rust
store.delete(namespace, "Schedule", &name, &previous).await?;
```

- [ ] **Step 5: Move existing list and action authorization to Schedule resources.** Keep HTTP routes, paging keys and `{kind,owner}` bodies unchanged. List still admits collection access once and filters individual rows, but individual decisions now expose exact schedule name/project. Update `resource()` to return the Task 4 Schedule entity for both nested and standalone rows. Add `source` and agent `target` in conversion from `ScheduleRow`; workflows have no agent target. Preserve pause/resume/history semantics and ensure run-now of a resource with `target_ready=false` returns an explicit target-not-ready problem, never starts a task.
- [ ] **Step 6: Test all externally visible behavior.** Stateful cases: PUT then PATCH preserves nested `input` object keys per RFC 7396, `input:null` resets to `{}`, removing timezone defaults UTC, removing required target fails, PUT drops omitted optional keys; list shows source/target/project; read/pause/run filters distinguish same owner with different names; create/retarget denied without `agent::invoke`; cadence-only edit allowed with update permission; GitOps cannot be adopted/deleted; resourceVersion races return 409 without mutating another writer's CR.

```bash
scripts/remote.sh scripts/cargo.sh test -p daimyo-api --test api standalone_schedule
scripts/remote.sh scripts/cargo.sh test -p daimyo-api
```

Expected: correct 202/204 documents, 403 policy denials, 409 ownership/collision conflicts, 422 invalid input; no task records from authoring checks.
- [ ] **Step 7: Commit.** `git add crates/daimyo-api && git commit -m "feat: manage standalone schedules through the API"`.

## Task 6: Fire Static Resource Input Through Both Clock and Run-Now

**Files:**
- Modify: `crates/daimyo-workflow/src/{schedule,lib}.rs`, `tests/schedules.rs`, `crates/daimyo-api/src/routes/schedules.rs`, `tests/api.rs`.

**Interfaces:**
- Consumes: `ScheduleRow` source/JSON/target-ready fields; unchanged `schedule_principal`, task admission and trigger signing.
- Produces: `pub fn schedule_input(row: &ScheduleRow, at: DateTime<Utc>) -> Result<serde_json::Value, String>`, exported by `daimyo_workflow`; both automatic and manual fire paths consume it.
- Preserves: nested CEL input semantics, advisory lock/claim/slot advance/overlap/jitter/idempotency logic and workflow dispatch.

- [ ] **Step 1: Add failing input tests and a real schedule-loop test.** For a resource input `{"message":"hello","scheduledAt":"spoof"}` at `2026-10-25T07:00:00Z`, assert `message` unchanged and scheduledAt parsed equal to the slot. For omitted input, assert only scheduledAt. For nested `source='spec'`, assert the original CEL result is unchanged, including the empty-object behavior when CEL is absent.

```rust
let input = daimyo_workflow::schedule_input(&row, at("2026-10-25T07:00:00Z")).unwrap();
assert_eq!(input["message"], "hello");
assert_eq!(DateTime::parse_from_rfc3339(input["scheduledAt"].as_str().unwrap()).unwrap(),
    DateTime::parse_from_rfc3339("2026-10-25T07:00:00Z").unwrap());
```

For loop assertions extend `RecordingLauncher` in the existing harness to retain accepted inputs/principals/triggers as well as idempotency keys, without changing its `TaskLauncher::start_task -> Result<TaskRef, Problem>` signature. Assert output task input and signed-identity source, not calls to the new helper. Real admission/finished-task behavior is covered by Task 8's actual cluster echo test.
- [ ] **Step 2: Run red.** `scripts/remote.sh scripts/cargo.sh test -p daimyo-workflow --test schedules resource_input`.
- [ ] **Step 3: Implement and reuse one source-aware evaluator.**

```rust
pub fn schedule_input(row: &ScheduleRow, at: DateTime<Utc>) -> Result<Value, String> {
    match row.source.as_str() {
        "spec" => evaluate_input(row.input.as_deref(), at),
        "resource" => {
            let mut object = row.input_json.as_ref().and_then(Value::as_object)
                .cloned().ok_or_else(|| "resource schedule input is not an object".to_owned())?;
            object.insert("scheduledAt".to_owned(), json!(at.to_rfc3339()));
            Ok(Value::Object(object))
        }
        source => Err(format!("unknown schedule source {source}")),
    }
}
```

Replace both workflow clock input evaluation and API run-now's duplicate CEL evaluator with this function; delete the now-unused API evaluator/imports. Automatic fire uses the claimed nominal slot, not delayed wall time; run-now uses its captured manual invocation timestamp. Keep schedule principal `service:schedule:<org>/agent/<target>/<name>` and existing idempotency keys.

- [ ] **Step 4: Enforce no-fire readiness at the last responsible point.** Due selection excludes unavailable resources. Immediately before dispatch re-resolve target and operation using the existing admission path; a target removed after the claim must not fall through to another revision/project. A missing target launches nothing and remains represented as an unavailable schedule, not deleted. Use target-change reconciliation from Task 3 to refresh status. Manual run-now uses the same readiness check. Do not set `paused=true` for target absence: operator pause and target availability are independent.
- [ ] **Step 5: Run regression cases.** Add resource variants of two-replica exactly-once, paused, resume-next-future, overlap skip and deleted-resource tests; retain legacy workflow/CEL/DST tests. Run:

```bash
scripts/remote.sh scripts/cargo.sh test -p daimyo-workflow --test schedules
scripts/remote.sh scripts/cargo.sh test -p daimyo-api --test api schedule
```

Expected: original nested behaviors pass, automatic and manual resource launches see identical static-input merge/identity semantics, target disappearance produces no task.
- [ ] **Step 6: Commit.** `git add crates/daimyo-workflow crates/daimyo-api/src/routes/schedules.rs crates/daimyo-api/tests/api.rs && git commit -m "feat: fire standalone schedule JSON input with signed schedule identity"`.

## Task 7: Complete CLI and Public Design Documentation

**Files:**
- Modify: `bins/daimyoctl/src/{lib,commands}.rs`, `tests/cli.rs`.
- Modify: `docs/specs/2026-10-06-daimyo-v1-design.md`, `docs/ops/upgrades.md`.

**Interfaces:**
- Consumes: existing `SchedulesAction`, CLI `Client`, project/org argument conventions, Task 5 routes/documents.
- Produces: `daimyoctl schedules put NAME --org ORG --project PROJECT --file FILE`, `patch` with the same flags, and `delete NAME --org ORG --project PROJECT`; existing ls/get/pause/resume/run-now unchanged.
- Produces: CLI `ScheduleDoc` deserialization/display includes `source`, `project`, `target`; API JSON remains camelCase.

- [ ] **Step 1: Add failing argument and document tests.** Existing `bins/daimyoctl/tests/cli.rs::parse(&[&str])` is the helper:

```rust
let cli = parse(&["schedules", "put", "hourly", "--org", "personal",
    "--project", "personal", "--file", "/tmp/hourly.json"]);
assert!(matches!(cli.command,
    Command::Schedules { action: daimyoctl::SchedulesAction::Put { .. } }));
```

Add patch/delete argument checks and JSON decode/display of a `source=resource` target, including camelCase nextFireAt. Existing `get` must still display a nested schedule.
- [ ] **Step 2: Run red.** `scripts/remote.sh scripts/cargo.sh test -p daimyoctl --test cli schedules`.
- [ ] **Step 3: Implement variants and handlers with the existing client/file-reading/URL encoding conventions.** Read JSON from the specified path, reject a nonobject before request, submit exactly the resource spec for PUT and merge patch for PATCH. A representative complete create body for docs and tests is:

```json
{"target":{"agent":"echo","operation":"say"},"cron":"0 7 * * *","timezone":"America/Toronto","input":{"message":"hello"},"overlap":"skip","jitter":"60s"}
```

Do not make CLI tests merely assert a mocked HTTP forwarding body. Exercise invalid files/arguments and output interpretation; actual API persistence/behavior is covered by Task 8. No CLI flag or alias named `--adopt`.
- [ ] **Step 4: Replace the relevant section 12.6 paragraphs with the complete public resource contract.** Keep existing nested scheduling semantics, then add the actual CR example, JSON vs CEL distinction, UTC/stable/skip defaults, scheduledAt precedence, source identity, conflict key, source-safe Agent deletion, missing target/recovery and pause behavior, managed ownership labels, PUT/PATCH/DELETE responses and asynchronous list convergence, exact `agent::invoke` authoring check, named Schedule Cedar entity and all seven action names. Update section 7.4 references where existing schedule actions are described as Agent/Workflow decisions. State that GitOps CR authors use Kubernetes RBAC, while API callers additionally pass Cedar checks.

Add this policy-migration note: existing org policies that explicitly scope `schedule::*` to Agent/Workflow entity IDs must migrate to Schedule entities; project-parent/org-based permissions are preserved through ancestry. Policies must never use a guessed `task::create` action.
- [ ] **Step 5: Add the upgrade runbook entry.** Explain 0049 is additive, CRD must precede server startup, do not enable resources during mixed-version rollout, and after resources exist an old server is not a valid rollback because its owner deletion can remove them. Roll forward or disable/delete standalone CRs under an approved recovery procedure before considering downgrade; do not drop the JSON/source columns. Record the exact aether Schedule CRD address and dependency from Task 9.
- [ ] **Step 6: Run green and commit.**

```bash
scripts/remote.sh scripts/cargo.sh test -p daimyoctl --test cli
scripts/remote.sh scripts/cargo.sh test -p daimyo-types --test crd_pruning
git add bins/daimyoctl docs/specs/2026-10-06-daimyo-v1-design.md docs/ops/upgrades.md
git commit -m "feat: expose standalone schedules in CLI and document resource semantics"
```

## Task 8: Prove the Full Resource Lifecycle in an Isolated Installation

**Files:**
- Modify: `scripts/e2e-aether.sh`, `crates/daimyo-api/tests/api.rs`, `crates/daimyo-config/tests/mirror.rs`, `crates/daimyo-config/tests/compile.rs`, `crates/daimyo-workflow/tests/schedules.rs`.

**Interfaces:**
- Consumes: all prior tasks, existing e2e echo agent and `--m8` schedule/restart gate.
- Produces: `scripts/e2e-aether.sh --tag "$RELEASE_SHA" --m3 --m8` proves standalone lifecycle alongside existing nested schedules, with actual CRs/Postgres/task admission/echo workload, and leaves no ephemeral resources.

- [ ] **Step 1: Extend the existing `--m8` block with these actual HTTP assertions against its isolated org/project/echo agent.** Use the gate's existing token/URL/query helpers rather than adding static credentials. The sequence is executable shell logic; bind `schedule_url` and `schedule_actions` from the gate's existing org/project names and use its authenticated request helper:

```bash
name=standalone-probe
body='{"target":{"agent":"echo","operation":"say"},"cron":"* * * * *","input":{"message":"standalone-probe"},"overlap":"skip"}'
# The gate's authenticated curl helper must make this PUT, then poll list until mirrored.
# Assert the document, not merely HTTP success:
jq -e '.source == "resource" and .kind == "agent" and .owner == "echo" and .target.operation == "say"' "$TMP/standalone-created.json"
jq -e '.items | any(.name == "standalone-probe" and .source == "resource")' "$TMP/standalone-list.json"
```

Implement all actual requests and bounded polls in the existing block: PUT, list convergence, PATCH input/cron, automatic fire, manual run-now, pause across a future cron slot, resume and next future fire, DELETE and list removal. Observe task inputs/outputs and trigger identity; automatic input must contain the nominal scheduledAt and manual input a valid invocation time. Compare task IDs to detect duplicates, not just count HTTP responses. Poll with finite deadlines using the gate's existing wait helpers.

- [ ] **Step 2: Add the independent safety cases.** Reapply the target Agent while the resource exists and verify resource runtime state survives; attempt a same-owner nested name collision through API (409) and GitOps (Ready=False); use a principal allowed schedule-create but not `agent::invoke` and assert 403/no CR/task; delete the target operation and prove retained Schedule Ready=False/no fire, restore it and prove recovery. Restart the server between reconcile and due fire and verify one task per slot. Delete a Schedule while the controller is stopped, restart and prove relist removes its row. Test GitOps Schedule remains API read-only.

- [ ] **Step 3: Preserve cluster-scoped CRD ownership safety.** The existing gate tracks only CRDs it created; add Schedule to that same tracking rather than unconditionally deleting it. A pre-existing CRD is never deleted by teardown. New schedule instances use the isolated installation label. When schema upgrades are needed in the shared cluster, apply them through aether Task 9's declared CRD resource first; do not force-edit shared existing CRDs from the gate.
- [ ] **Step 4: Run the complete remote suite serially before release.** Refresh sqlx metadata as in Task 2 if queries changed, pull it back, then:

```bash
scripts/remote.sh scripts/cargo.sh test --workspace
scripts/remote.sh scripts/cargo.sh clippy --workspace --all-targets -- -D warnings
scripts/remote.sh cargo fmt --all -- --check
```

If formatting is needed, run remote fmt and pull back only its changed source files before the next sync; do not replace unrelated local changes. Expected: all pass with real service dependencies, no skipped schedule acceptance tests.
- [ ] **Step 5: Commit gate and final fixture changes.** `git add scripts/e2e-aether.sh crates/daimyo-api/tests crates/daimyo-config/tests crates/daimyo-workflow/tests .sqlx && git commit -m "test: verify standalone schedule lifecycle and isolation end to end"`.

## Task 9: Release, Deploy the Schedule CRD and Server, and Smoke Production

**Files:**
- Modify: `~/projects/aether/tofu/home/kubernetes/daimyo.tf` (only owned hunks).
- Consume: released `~/projects/daimyo/deploy/helm/daimyo` chart and generated `crds/daimyo-schedules.yaml`; no production agent definition changes.

**Interfaces:**
- Consumes: `RELEASE_SHA` (full merged Daimyo commit SHA), CI-published server digest for that SHA, Task 8 gate, production org/project/agent/operation selected by live reads.
- Produces: `module.home.module.kubernetes.kubectl_manifest.daimyo_schedule_crd`, Helm dependency on that resource, `local.daimyo_server_tag` pinned to released digest, healthy deployment, smoke evidence and no remaining throwaway schedule.
- Deployment is via `module.home.module.kubernetes.helm_release.daimyo`, **not** a direct Helm upgrade or imperative production CRD apply.

- [ ] **Step 1: Land and publish the reviewed Daimyo release.** Fast-forward the release branch into main only when its reviews/gates pass; use normal push (no force), wait for all required GitLab pipeline jobs including server image and unchanged-image tags. Set the real SHA from the merged checkout:

```bash
cd ~/projects/daimyo-wt/standalone-schedules
RELEASE_SHA=$(git rev-parse HEAD)
git push origin HEAD:main
GITLAB_HOST=gitlab.home.shdr.ch glab ci status --branch main
export RELEASE_SHA
```

If origin/main advanced, integrate it normally, rerun affected gates and reset RELEASE_SHA to the actual landed commit. Do not push a stale branch over main. Record the CI pipeline URL and SHA. Do not publish a made-up image tag or rebuild locally.

- [ ] **Step 2: Resolve immutable server digest and update the ordinary chart checkout safely.**

```bash
repo_id=$(GITLAB_HOST=gitlab.home.shdr.ch glab api 'projects/so%2Fdaimyo/registry/repositories?per_page=100' | jq -r '.[] | select(.name == "daimyo-server") | .id')
SERVER_DIGEST=$(GITLAB_HOST=gitlab.home.shdr.ch glab api "projects/so%2Fdaimyo/registry/repositories/$repo_id/tags/$RELEASE_SHA" | jq -er '.digest | select(startswith("sha256:"))')
cd ~/projects/daimyo
git status --short
git fetch origin
git merge --ff-only "$RELEASE_SHA"
test "$(git rev-parse HEAD)" = "$RELEASE_SHA"
```

Do not reset/checkout over uncommitted sibling-checkout work. If it cannot fast-forward because it contains other work, use an approved clean release checkout and change `daimyo_chart_path` explicitly in the aether plan, rather than silently using another version. Only server/chart change is required; keep sidecar/harness digests unchanged unless CI/review proves they must change.

- [ ] **Step 3: Add the separately applied Schedule CRD to aether and pin the server digest.** Follow the Agent CRD precedent exactly:

```hcl
resource "kubectl_manifest" "daimyo_schedule_crd" {
  depends_on = [terraform_data.daimyo_chart_present]
  yaml_body = file("${local.daimyo_chart_path}/crds/daimyo-schedules.yaml")
  server_side_apply = true
}
```

Add `kubectl_manifest.daimyo_schedule_crd` to `helm_release.daimyo.depends_on`. Set `daimyo_server_tag` to the actual SERVER_DIGEST and annotate the release SHA/migration 0049 in the existing release comment. The Agent CRD resource stays managed; do not assume Helm upgrades install/update CRDs from `crds/`.

- [ ] **Step 4: Preflight credentials/context, back up PostgreSQL, and apply only the new CRD first.**

```bash
cd ~/projects/aether
nix develop --command task login:status
nix develop --command kubectl config current-context
nix develop --command kubectl -n daimyo-system get clusters.postgresql.cnpg.io daimyo-pg
nix develop --command kubectl -n daimyo-system get backups.postgresql.cnpg.io -o json > /tmp/daimyo-backups.json
```

Expected context: `admin@aether-k8s`. From `/tmp/daimyo-backups.json` copy the most recent completed backup's `spec` (including its Barman plugin settings) into a new Backup named `daimyo-before-standalone-<UTC timestamp>`, same namespace and cluster. Submit this one-off pre-migration backup under the approved release procedure; do not invent an obsolete `barmanObjectStore` spec. Wait for `.status.phase == "completed"` and save evidence before migrating. Production live mutations outside IaC require the explicit approval described in aether instructions, including this backup request if not covered by the approved release procedure.

After obtaining the required one-off-backup approval, execute in the aether Nix shell:

```bash
BACKUP="daimyo-before-standalone-$(date -u +%Y%m%d%H%M%S)"
jq --arg name "$BACKUP" '[.items[] | select(.spec.cluster.name == "daimyo-pg" and .status.phase == "completed")] | sort_by(.metadata.creationTimestamp) | last | if . == null then error("No completed Daimyo backup to copy; inspect the declared CNPG backup configuration before release") else {apiVersion:"postgresql.cnpg.io/v1",kind:"Backup",metadata:{name:$name,namespace:"daimyo-system"},spec:.spec} end' /tmp/daimyo-backups.json > /tmp/daimyo-before-standalone-backup.json
kubectl create -f /tmp/daimyo-before-standalone-backup.json
kubectl -n daimyo-system wait --for=jsonpath='{.status.phase}'=completed "backup/$BACKUP" --timeout=900s
kubectl -n daimyo-system get "backup/$BACKUP" -o json > /tmp/daimyo-before-standalone-backup-result.json
```

```bash
nix develop --command bash -c 'export VAULT_ADDR=https://bao.home.shdr.ch VAULT_TOKEN=$(cat ~/.aether-toolbox/bao/token); tofu -chdir=tofu plan -input=false -lock-timeout=120s -target=module.home.module.kubernetes.kubectl_manifest.daimyo_schedule_crd -out=/tmp/daimyo-schedule-crd.plan'
nix develop --command bash -c 'tofu -chdir=tofu show -json /tmp/daimyo-schedule-crd.plan | jq -r '\''.resource_changes[] | select(.change.actions != ["no-op"]) | [.address, (.change.actions|join(","))] | @tsv'\'''
```

Only the new CRD and necessary chart-presence dependency may change. Stop for unrelated changes; never apply other uncommitted aether edits as a shortcut.

```bash
nix develop --command bash -c 'export VAULT_ADDR=https://bao.home.shdr.ch VAULT_TOKEN=$(cat ~/.aether-toolbox/bao/token); tofu -chdir=tofu apply -input=false /tmp/daimyo-schedule-crd.plan'
nix develop --command kubectl wait --for=condition=Established crd/schedules.daimyo.shdr.ch --timeout=120s
```

- [ ] **Step 5: Run the isolated released-image gate before touching the production server.**

```bash
cd ~/projects/daimyo-wt/standalone-schedules
nix develop ~/projects/aether --command scripts/e2e-aether.sh --tag "$RELEASE_SHA" --m3 --m8
```

Expected: Task 8 standalone tests and existing M3/M8 tests pass, ephemeral namespaces removed, pre-existing CRDs retained. Capture output. This first release applies the new shared CRD before the isolated gate, but does not yet change the production server or create production Schedule instances.

- [ ] **Step 6: Target-plan the production Helm release, inspect JSON, then apply the saved plan.**

```bash
cd ~/projects/aether
nix develop --command bash -c 'export VAULT_ADDR=https://bao.home.shdr.ch VAULT_TOKEN=$(cat ~/.aether-toolbox/bao/token); tofu -chdir=tofu plan -input=false -lock-timeout=120s -target=module.home.module.kubernetes.helm_release.daimyo -target=module.home.module.kubernetes.kubectl_manifest.daimyo_schedule_crd -out=/tmp/daimyo-standalone.plan'
nix develop --command bash -c 'tofu -chdir=tofu show -json /tmp/daimyo-standalone.plan | jq -r '\''.resource_changes[] | select(.change.actions != ["no-op"]) | [.address, (.change.actions|join(","))] | @tsv'\'''
```

Inspect changed Helm values as well as addresses. Allowed changes are the intended server digest, Schedule RBAC/chart content and new CRD dependency; no unrelated agent specs, databases, Secrets, sidecar/harness pins or destructive actions. If a changed local chart also changes existing CRDs, review and separately target their existing kubectl_manifest resources before the release; do not sneak unreviewed schema updates into it.

```bash
nix develop --command bash -c 'export VAULT_ADDR=https://bao.home.shdr.ch VAULT_TOKEN=$(cat ~/.aether-toolbox/bao/token); tofu -chdir=tofu apply -input=false /tmp/daimyo-standalone.plan'
nix develop --command kubectl -n daimyo-system rollout status deployment/daimyo-server --timeout=900s
curl -fsS https://daimyo.home.shdr.ch/readyz
```

The pre-upgrade hook runs migration 0049. Verify every serving pod image is the released digest and no old replica remains before smoke-creating resources. Read migration job logs on failure; do not rerun blindly. Schema is additive, but an older binary must not coexist with newly enabled standalone resources. After migration/resources exist use roll-forward recovery, not blind Helm rollback.

- [ ] **Step 7: Run production smoke against a verified existing cheap operation.** Use live read-only Agent/list/operation data to select an existing `echo.say`-style operation in `personal` whose object input allows an extra `scheduledAt` field and whose successful output is recognizable. Do not use a notes/feed writer or create/edit a production agent. Obtain a fresh operator Daimyo token by the established login flow and put it in `DAIMYO_TOKEN` without logging it. Bind `SMOKE_AGENT`, `SMOKE_OPERATION`, `SMOKE_INPUT` from the verified operation's schema, then execute the following in the Nix dev shell (SMOKE_INPUT is a JSON object with a recognizable echo marker):

```bash
set -euo pipefail
: "${DAIMYO_TOKEN:?Use an operator token allowed schedule mutations and agent::invoke}"
: "${SMOKE_AGENT:?Select an existing harmless agent}"
: "${SMOKE_OPERATION:?Select its harmless operation}"
: "${SMOKE_INPUT:?Supply a schema-valid JSON object}"
jq -e 'type == "object"' <<<"$SMOKE_INPUT" >/dev/null
BASE=https://daimyo.home.shdr.ch
ORG=personal
PROJECT=personal
NAME="standalone-smoke-$(date -u +%Y%m%d%H%M%S)"
URL="$BASE/v1/orgs/$ORG/projects/$PROJECT/schedules/$NAME"
ACTIONS="$BASE/v1/orgs/$ORG/schedules/$NAME"
TARGET=$(jq -nc --arg owner "$SMOKE_AGENT" '{kind:"agent",owner:$owner}')
auth=(-H "Authorization: Bearer $DAIMYO_TOKEN" -H 'Content-Type: application/json')
cleanup() { curl -fsS "${auth[@]}" -X DELETE "$URL" >/dev/null; }
trap cleanup EXIT
SPEC=$(jq -nc --arg agent "$SMOKE_AGENT" --arg operation "$SMOKE_OPERATION" --argjson input "$SMOKE_INPUT" '{target:{agent:$agent,operation:$operation},cron:"* * * * *",timezone:"UTC",input:$input,overlap:"skip"}')
curl -fsS "${auth[@]}" -X PUT "$URL" -d "$SPEC" | tee /tmp/daimyo-standalone-smoke-created.json | jq -e --arg name "$NAME" '.name == $name and .source == "resource" and .project == "personal"'
schedule_row() {
  local cursor='' page
  for page in $(seq 1 100); do
    curl -fsS "${auth[@]}" --get "$BASE/v1/orgs/$ORG/schedules" --data-urlencode 'limit=100' --data-urlencode "cursor=$cursor" > /tmp/daimyo-standalone-smoke-list.json
    if jq -e --arg name "$NAME" '.items[] | select(.name == $name and .source == "resource")' /tmp/daimyo-standalone-smoke-list.json; then return 0; fi
    cursor=$(jq -r '.nextCursor // empty' /tmp/daimyo-standalone-smoke-list.json)
    test -n "$cursor" || return 1
  done
  return 1
}
found=false
for attempt in $(seq 1 30); do
  if schedule_row > /tmp/daimyo-standalone-smoke-row.json; then found=true; break; fi
  sleep 2
done
test "$found" = true
RUN_ID=$(curl -fsS "${auth[@]}" -X POST "$ACTIONS:run-now" -d "$TARGET" | jq -er .runId)
finished=false
for attempt in $(seq 1 90); do
  curl -fsS "${auth[@]}" "$BASE/v1/tasks/$RUN_ID" > /tmp/daimyo-standalone-smoke-task.json
  if jq -e '.state == "succeeded"' /tmp/daimyo-standalone-smoke-task.json >/dev/null; then finished=true; break; fi
  if jq -e '.state == "failed" or .state == "cancelled" or .state == "rejected"' /tmp/daimyo-standalone-smoke-task.json >/dev/null; then cat /tmp/daimyo-standalone-smoke-task.json; exit 1; fi
  sleep 2
done
test "$finished" = true
curl -fsS "${auth[@]}" -X POST "$ACTIONS:pause" -d "$TARGET" | jq -e '.paused == true'
```

Continue in the same shell to prove the actual cron loop and pause/resume lifecycle (the manual task alone is not acceptance):

```bash
wait_task() {
  local id=$1 attempt
  for attempt in $(seq 1 90); do
    curl -fsS "${auth[@]}" "$BASE/v1/tasks/$id" > "/tmp/daimyo-standalone-task-$id.json"
    if jq -e '.state == "succeeded"' "/tmp/daimyo-standalone-task-$id.json" >/dev/null; then return 0; fi
    if jq -e '.state == "failed" or .state == "cancelled" or .state == "rejected"' "/tmp/daimyo-standalone-task-$id.json" >/dev/null; then cat "/tmp/daimyo-standalone-task-$id.json"; return 1; fi
    sleep 2
  done
  return 1
}
# Resume because the preceding manual-fire probe ended paused.
curl -fsS "${auth[@]}" -X POST "$ACTIONS:resume" -d "$TARGET" | jq -e '.paused == false'
AUTO_ID=''
for attempt in $(seq 1 90); do
  schedule_row > /tmp/daimyo-standalone-smoke-row.json
  AUTO_ID=$(jq -r '.lastRunId // empty' /tmp/daimyo-standalone-smoke-row.json)
  if test -n "$AUTO_ID" && test "$AUTO_ID" != "$RUN_ID"; then break; fi
  sleep 2
done
test -n "$AUTO_ID"
test "$AUTO_ID" != "$RUN_ID"
wait_task "$AUTO_ID"
curl -fsS "${auth[@]}" -X POST "$ACTIONS:pause" -d "$TARGET" > /tmp/daimyo-standalone-paused.json
jq -e '.paused == true' /tmp/daimyo-standalone-paused.json
PAUSED_STATE=$(jq -c '[.lastSlot,.lastRunId]' /tmp/daimyo-standalone-paused.json)
sleep 130
schedule_row > /tmp/daimyo-standalone-after-pause.json
test "$(jq -c '[.lastSlot,.lastRunId]' /tmp/daimyo-standalone-after-pause.json)" = "$PAUSED_STATE"
curl -fsS "${auth[@]}" -X POST "$ACTIONS:resume" -d "$TARGET" | jq -e '.paused == false'
RESUMED_ID=''
for attempt in $(seq 1 90); do
  schedule_row > /tmp/daimyo-standalone-smoke-row.json
  RESUMED_ID=$(jq -r '.lastRunId // empty' /tmp/daimyo-standalone-smoke-row.json)
  if test -n "$RESUMED_ID" && test "$RESUMED_ID" != "$AUTO_ID"; then break; fi
  sleep 2
done
test -n "$RESUMED_ID"
test "$RESUMED_ID" != "$AUTO_ID"
wait_task "$RESUMED_ID"
curl -fsS "${auth[@]}" -X PATCH "$URL" -d '{"cron":"0 0 1 1 *"}' | jq -e '.cron == "0 0 1 1 *"'
curl -fsS "${auth[@]}" -X DELETE "$URL"
deleted=false
for attempt in $(seq 1 30); do
  if ! schedule_row >/dev/null; then deleted=true; break; fi
  sleep 2
done
test "$deleted" = true
kubectl -n org-personal get schedule "$NAME" --ignore-not-found -o name > /tmp/daimyo-standalone-deleted-cr.txt
test ! -s /tmp/daimyo-standalone-deleted-cr.txt
trap - EXIT
printf 'manual=%s automatic=%s resumed=%s deleted=%s\n' "$RUN_ID" "$AUTO_ID" "$RESUMED_ID" "$NAME"
```

Inspect the actual manual/automatic/resumed task input/output and trigger using the task records/events saved by these calls. `scheduledAt` must parse as RFC3339 and `trigger.by` must equal `service:schedule:personal/agent/$SMOKE_AGENT/$NAME`; assert the recognizable echo marker in output. Confirm no task with this exact principal began during the saved pause interval or after deletion using the task list and its returned cursors. Never substitute PUT metadata for signed attribution evidence, and never delete the target agent.

- [ ] **Step 8: Commit only aether's release hunks locally and record outcome.**

```bash
cd ~/projects/aether
git add -p tofu/home/kubernetes/daimyo.tf
git diff --cached -- tofu/home/kubernetes/daimyo.tf
git commit -m "feat: deploy standalone Daimyo schedules and Schedule CRD"
```

Do not stage or push Shedrach's other changes. Handoff evidence includes release SHA/pipeline, image digest, CRD Established, saved-plan change addresses, successful backup, rollout, manual/automatic/resumed task IDs, pause interval with unchanged slot, and confirmed deletion. This task completes only with the deployed software and successful production smoke, not merely a saved plan or green unit tests.

## Self-Review and Acceptance Map

- Resource, structural schema, object-only input, cron/timezone/jitter validation: Task 1.
- Additive migration, `source`, canonical target columns, static JSON, source-safe replace/delete, collisions, atomic retarget and UID safety: Task 2.
- GitOps/API CR mirroring, status, installation isolation, missing operation/agent, target recovery, invalid-update disabling and relist deletion: Task 3.
- Exact `agent::invoke` authoring check with caller context, Schedule entity and seven scoped actions: Task 4.
- PUT/PATCH/DELETE, ownership/adoption, RFC 7396, list documents, existing actions, OpenAPI and API error behavior: Task 5.
- Automatic/manual input merge, scheduledAt precedence, unchanged signed trigger, nested CEL preservation, overlap/claim semantics: Task 6.
- CLI, v1 section 12.6 and authz/upgrade documentation: Task 7.
- Every design Verification case (create/update/delete/list/fire/pause/resume/run-now, preserve rows, reject collision, deny uninvokable targets), plus actual task completion/restart: Task 8.
- Released immutable image, separate aether Schedule CRD, inspected targeted plans, deploy and production create/fire/pause/resume/delete evidence: Task 9.
- Type consistency: nested `ScheduleSpec` stays nested; standalone is `ScheduleResourceSpec`; action-body `ScheduleTarget` stays `{kind,owner}` and is distinct from `ScheduleTargetSpec`; `ScheduleDoc.project` already exists; standalone remains `kind=agent/source=resource`. No public API-contract changes are required.
- Required internal policy cutover: current schedule actions target Agent/Workflow, whereas named schedule policies need the newly added Schedule entity. Update baseline, callers, tests and docs together; no compatibility alias or parallel authorization path.
- Plan-only delivery: no source changes, builds, tests, production reads or deployments were executed while writing this document. All execution commands and expected outcomes are future acceptance steps.
