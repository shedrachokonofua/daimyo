//! Managed CR writes. The controller remains the only compiler/publisher of revisions.
//! Writes retry stale resource versions, never field ownership conflicts or replacement CRs.
use crate::{
    dto::AgentView,
    extract::Path,
    state::{ApiState, not_found, unavailable, unavailable_store},
};
use async_trait::async_trait;
use axum::{
    Json,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_config::{
    SchemaResolver, compile_revision, validate_git_grants, validate_grant_secrets,
    validate_tunnel_grants,
};
use daimyo_types::{
    crd::{
        Agent, AgentSpec, BundleVersion, ConfigBundle, ConfigBundleSpec, FreeformJson, ProjectSpec,
        Workflow, WorkflowSpec,
    },
    ids::{AgentName, OrgName, ProjectName, is_dns_label},
    principal::Principal,
    problem::{Problem, ProblemKind},
};
use kube::{
    Api, CustomResourceExt,
    api::{DeleteParams, ListParams, Patch, PatchParams, PostParams, Preconditions},
    core::{ApiResource, DynamicObject, GroupVersionKind},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc};

const MANAGED: &str = "daimyo.shdr.ch/managed-by";
const INSTANCE: &str = "daimyo.shdr.ch/instance";
const MANAGER: &str = "daimyo-api";

/// CR operations shared by production Kubernetes and deterministic test stores.
#[async_trait]
pub trait ManagedCrStore: Send + Sync {
    /// This installation's ownership label.
    fn instance(&self) -> &str;
    /// Read the live CR, not the asynchronously mirrored SQL row.
    async fn get(&self, namespace: &str, kind: &str, name: &str) -> Result<Option<Value>, Problem>;
    /// List live resources, including resources not managed by the API.
    async fn list(&self, namespace: &str, kind: &str) -> Result<Vec<Value>, Problem>;
    /// Create without adoption, or replace using the live resourceVersion.
    async fn apply(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
        document: Value,
        previous: Option<&Value>,
    ) -> Result<Value, Problem>;
    /// Delete with UID and resourceVersion preconditions.
    async fn delete(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
        previous: &Value,
    ) -> Result<(), Problem>;
    /// Resolve compiler inputs in the org's configuration namespace.
    fn schemas(&self, namespace: &str) -> Arc<dyn SchemaResolver>;
}

/// Kubernetes-backed managed CR store.
pub struct KubeManagedCrStore {
    client: kube::Client,
    instance: String,
}
impl KubeManagedCrStore {
    /// Use the server's existing client and installation name.
    pub fn new(client: kube::Client, instance: impl Into<String>) -> Self {
        Self {
            client,
            instance: instance.into(),
        }
    }
    fn api(&self, namespace: &str, kind: &str) -> Api<DynamicObject> {
        let (group, version) = if kind == "ConfigMap" {
            ("", "v1")
        } else {
            ("daimyo.shdr.ch", "v1alpha1")
        };
        let resource = ApiResource::from_gvk(&GroupVersionKind::gvk(group, version, kind));
        Api::namespaced_with(self.client.clone(), namespace, &resource)
    }
}
fn kube_problem(error: kube::Error) -> Problem {
    match &error {
        kube::Error::Api(status) if status.code == 409 => conflict(&status.message),
        kube::Error::Api(status) if status.code == 404 => {
            Problem::new(ProblemKind::NotFound).with_detail(&status.message)
        }
        kube::Error::Api(status) if matches!(status.code, 400 | 422) => invalid(&status.message),
        _ => unavailable(format!("Kubernetes write failed: {error}")),
    }
}

fn resource_version_conflict(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(status)
        if status.code == 409
            && status.reason == "Conflict"
            && (status.message.contains("the object has been modified")
                || status.message.contains("ResourceVersion in the precondition")
                || status.message.contains("ResourceVersion in precondition"))
            && !status.message.contains("conflict with"))
}

async fn kube_request<T>(
    request: impl Future<Output = Result<T, kube::Error>>,
) -> Result<T, Problem> {
    tokio::time::timeout(std::time::Duration::from_secs(10), request)
        .await
        .map_err(|_| unavailable("Kubernetes configuration request timed out"))?
        .map_err(kube_problem)
}
#[async_trait]
impl ManagedCrStore for KubeManagedCrStore {
    fn instance(&self) -> &str {
        &self.instance
    }
    async fn get(&self, namespace: &str, kind: &str, name: &str) -> Result<Option<Value>, Problem> {
        kube_request(self.api(namespace, kind).get_opt(name))
            .await?
            .map(|v| serde_json::to_value(v).map_err(|e| unavailable(e.to_string())))
            .transpose()
    }
    async fn list(&self, namespace: &str, kind: &str) -> Result<Vec<Value>, Problem> {
        kube_request(self.api(namespace, kind).list(&ListParams::default()))
            .await?
            .items
            .into_iter()
            .map(|v| serde_json::to_value(v).map_err(|e| unavailable(e.to_string())))
            .collect()
    }
    async fn apply(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
        mut document: Value,
        previous: Option<&Value>,
    ) -> Result<Value, Problem> {
        let api = self.api(namespace, kind);
        let live = if let Some(previous) = previous {
            std::borrow::Cow::Borrowed(previous)
        } else {
            // Atomic create prevents SSA from adopting a racing GitOps-created CR.
            let object: DynamicObject =
                serde_json::from_value(document.clone()).map_err(|e| invalid(e.to_string()))?;
            let created = kube_request(api.create(
                &PostParams {
                    field_manager: Some(MANAGER.into()),
                    ..Default::default()
                },
                &object,
            ))
            .await?;
            std::borrow::Cow::Owned(
                serde_json::to_value(created).map_err(|e| unavailable(e.to_string()))?,
            )
        };
        let uid = live["metadata"]["uid"]
            .as_str()
            .ok_or_else(|| conflict("managed resource has no UID"))?
            .to_owned();
        let mut live = live;
        for attempt in 0..5 {
            owned(self, &live)?;
            document["metadata"]["resourceVersion"] = live["metadata"]["resourceVersion"].clone();
            document["metadata"]["uid"] = json!(uid);
            let write = async {
                if let Some(fields) = apply_owned_fields(&live["metadata"]["managedFields"]) {
                    // Update and Apply are different manager identities. Transfer only
                    // our main-resource fields so SSA can prune omitted spec fields.
                    let migration = json!({"metadata": {
                        "uid": uid,
                        "resourceVersion": live["metadata"]["resourceVersion"],
                        "managedFields": fields
                    }});
                    let migrated = api
                        .patch(
                            name,
                            &PatchParams {
                                field_manager: Some(MANAGER.into()),
                                ..Default::default()
                            },
                            &Patch::Merge(&migration),
                        )
                        .await?;
                    document["metadata"]["resourceVersion"] =
                        json!(migrated.metadata.resource_version);
                }
                api.patch(name, &PatchParams::apply(MANAGER), &Patch::Apply(&document))
                    .await
            };
            let result = tokio::time::timeout(std::time::Duration::from_secs(10), write)
                .await
                .map_err(|_| unavailable("Kubernetes configuration request timed out"))?;
            match result {
                Ok(object) => {
                    return serde_json::to_value(object).map_err(|e| unavailable(e.to_string()));
                }
                Err(error) if attempt < 4 && resource_version_conflict(&error) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10 * (attempt + 1))).await;
                    let Some(fresh) = kube_request(api.get_opt(name)).await? else {
                        return Err(kube_problem(error));
                    };
                    if fresh.metadata.uid.as_deref() != Some(uid.as_str()) {
                        return Err(kube_problem(error));
                    }
                    live = std::borrow::Cow::Owned(
                        serde_json::to_value(fresh).map_err(|e| unavailable(e.to_string()))?,
                    );
                }
                Err(error) => return Err(kube_problem(error)),
            }
        }
        unreachable!("the final apply attempt always returns")
    }
    async fn delete(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
        previous: &Value,
    ) -> Result<(), Problem> {
        let api = self.api(namespace, kind);
        let uid = previous["metadata"]["uid"]
            .as_str()
            .ok_or_else(|| conflict("managed resource has no UID"))?;
        let mut version = previous["metadata"]["resourceVersion"]
            .as_str()
            .map(str::to_owned);
        for attempt in 0..5 {
            let params = DeleteParams {
                preconditions: Some(Preconditions {
                    uid: Some(uid.to_owned()),
                    resource_version: version.clone(),
                }),
                ..Default::default()
            };
            let result = tokio::time::timeout(
                std::time::Duration::from_secs(10),
                api.delete(name, &params),
            )
            .await
            .map_err(|_| unavailable("Kubernetes configuration request timed out"))?;
            match result {
                Ok(_) => return Ok(()),
                // A retry may race with another successful delete after its re-GET.
                Err(kube::Error::Api(status)) if attempt > 0 && status.code == 404 => {
                    return Ok(());
                }
                Err(error) if attempt < 4 && resource_version_conflict(&error) => {
                    tokio::time::sleep(std::time::Duration::from_millis(10 * (attempt + 1))).await;
                    let Some(fresh) = kube_request(api.get_opt(name)).await? else {
                        return Ok(());
                    };
                    if fresh.metadata.uid.as_deref() != Some(uid) {
                        return Err(kube_problem(error));
                    }
                    let fresh =
                        serde_json::to_value(fresh).map_err(|e| unavailable(e.to_string()))?;
                    owned(self, &fresh)?;
                    version = fresh["metadata"]["resourceVersion"]
                        .as_str()
                        .map(str::to_owned);
                }
                Err(error) => return Err(kube_problem(error)),
            }
        }
        unreachable!("the final delete attempt always returns")
    }
    fn schemas(&self, namespace: &str) -> Arc<dyn SchemaResolver> {
        Arc::new(daimyo_config::KubeConfigMapSchemas::new(
            self.client.clone(),
            namespace,
        ))
    }
}

fn apply_owned_fields(fields: &Value) -> Option<Vec<Value>> {
    let fields = fields.as_array()?;
    let is_ours = |entry: &Value| {
        entry["manager"].as_str() == Some(MANAGER)
            && entry["subresource"].as_str().is_none_or(str::is_empty)
    };
    if !fields
        .iter()
        .any(|entry| is_ours(entry) && entry["operation"] == "Update")
    {
        return None;
    }
    let mut preserved = Vec::with_capacity(fields.len());
    let mut ours = None;
    let mut owned_fields = json!({});
    for entry in fields {
        if is_ours(entry) && (entry["operation"] == "Update" || entry["operation"] == "Apply") {
            merge(&mut owned_fields, entry["fieldsV1"].clone());
            ours = Some(entry.clone());
        } else {
            preserved.push(entry.clone());
        }
    }
    let mut ours = ours.expect("our Update entry was present");
    ours["operation"] = json!("Apply");
    ours["fieldsV1"] = owned_fields;
    preserved.push(ours);
    Some(preserved)
}

fn validate_namespace(namespace: &str, org: &OrgName) -> Result<(), Problem> {
    if namespace != daimyo_types::crd::config_namespace(org) {
        return Err(unavailable(
            "org configuration namespace does not match the controller's org namespace",
        ));
    }
    Ok(())
}

async fn write_lock<'a>(
    state: &'a ApiState,
    org: &OrgName,
    project: &ProjectName,
    identity: Option<&str>,
) -> Result<sqlx::Transaction<'a, sqlx::Postgres>, Problem> {
    let mut tx = state.store().org_tx(org).await.map_err(unavailable_store)?;
    sqlx::query("SET LOCAL lock_timeout = '5s'")
        .execute(&mut *tx)
        .await
        .map_err(|error| unavailable_store(error.into()))?;
    // Identity locks precede project locks consistently across API replicas.
    if let Some(identity) = identity {
        sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))")
            .bind(format!("daimyo-api-idempotency:{org}"))
            .bind(identity)
            .execute(&mut *tx)
            .await
            .map_err(|error| unavailable_store(error.into()))?;
    }
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))")
        .bind(format!("daimyo-api-managed:{org}"))
        .bind(project.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|error| unavailable_store(error.into()))?;
    Ok(tx)
}

async fn write_lock_org<'a>(
    state: &'a ApiState,
    org: &OrgName,
    scope: &str,
) -> Result<sqlx::Transaction<'a, sqlx::Postgres>, Problem> {
    let mut tx = state.store().org_tx(org).await.map_err(unavailable_store)?;
    sqlx::query("SET LOCAL lock_timeout = '5s'")
        .execute(&mut *tx)
        .await
        .map_err(|error| unavailable_store(error.into()))?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))")
        .bind(format!("daimyo-api-managed:{org}"))
        .bind(scope)
        .execute(&mut *tx)
        .await
        .map_err(|error| unavailable_store(error.into()))?;
    Ok(tx)
}
fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}
fn conflict(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(detail)
}
fn owned(store: &dyn ManagedCrStore, object: &Value) -> Result<(), Problem> {
    let labels = &object["metadata"]["labels"];
    if labels[MANAGED].as_str() != Some("api")
        || labels[INSTANCE].as_str() != Some(store.instance())
    {
        return Err(conflict(
            "resource is not managed by this API installation; adoption is forbidden",
        ));
    }
    Ok(())
}
fn document(
    store: &dyn ManagedCrStore,
    namespace: &str,
    kind: &str,
    name: &str,
    spec: Value,
) -> Value {
    json!({"apiVersion":"daimyo.shdr.ch/v1alpha1","kind":kind,"metadata":{"name":name,"namespace":namespace,"labels":{MANAGED:"api",INSTANCE:store.instance()}},"spec":spec})
}
async fn admit(
    state: &ApiState,
    principal: &Principal,
    org: &OrgName,
    action: Action,
    resource: Resource,
) -> Result<(), Problem> {
    let authorizer = state.engine.authz.authorizer(org).await?;
    let decision = authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource,
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(unavailable_store)?;
    if decision.allowed {
        Ok(())
    } else {
        Err(Problem::new(ProblemKind::PolicyDenied)
            .with_extra("policies", json!(decision.policy_ids)))
    }
}
fn store(state: &ApiState) -> Result<&dyn ManagedCrStore, Problem> {
    state
        .managed_store
        .as_deref()
        .ok_or_else(|| unavailable("managed CR writes are not configured"))
}

fn schedule_entity(
    org: &OrgName,
    project: &ProjectName,
    name: &str,
    spec: &daimyo_types::crd::ScheduleResourceSpec,
) -> Resource {
    Resource::Schedule {
        org: org.clone(),
        project: project.clone(),
        kind: "agent".into(),
        owner: spec.target.agent.to_string(),
        name: name.to_owned(),
    }
}

fn schedule_spec(
    mut spec: Value,
    previous: Option<&Value>,
    project: &ProjectName,
    name: &str,
    patch: bool,
) -> Result<daimyo_types::crd::ScheduleResourceSpec, Problem> {
    if patch {
        let mut live = previous.ok_or_else(|| not_found("schedule", name))?["spec"].clone();
        merge(&mut live, spec);
        spec = live;
    }
    if !spec.is_object() {
        return Err(invalid("schedule spec must be an object"));
    }
    if spec.get("project").is_none() {
        spec["project"] = json!(project);
    }
    if spec["project"].as_str() != Some(project.as_str()) {
        return Err(invalid("spec.project must match the route project"));
    }
    let crd = serde_json::to_value(daimyo_types::crd::Schedule::crd())
        .map_err(|error| invalid(error.to_string()))?;
    reject_unknown(
        &spec,
        &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"],
        "spec",
    )?;
    serde_json::from_value(spec).map_err(|error| invalid(error.to_string()))
}

// Admission depends on the schedule identity and spec, not controller status or finalizers.
fn same_admitted_schedule(observed: Option<&Value>, current: Option<&Value>) -> bool {
    observed.map(|value| (&value["metadata"]["uid"], &value["spec"]))
        == current.map(|value| (&value["metadata"]["uid"], &value["spec"]))
}

pub(crate) async fn write_schedule(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
    name: String,
    spec: Value,
    patch: bool,
) -> Result<super::schedules::ScheduleDoc, Problem> {
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let store = store(state)?;
    let observed = store.get(&namespace, "Schedule", &name).await?;
    if observed
        .as_ref()
        .is_some_and(|value| value["spec"]["project"].as_str() != Some(project.as_str()))
    {
        return Err(conflict("schedule belongs to a different project"));
    }
    let typed = schedule_spec(spec.clone(), observed.as_ref(), &project, &name, patch)?;
    let action = if observed.is_some() {
        Action::ScheduleUpdate
    } else {
        Action::ScheduleCreate
    };
    let old: Option<daimyo_types::crd::ScheduleResourceSpec> = observed
        .as_ref()
        .map(|value| {
            serde_json::from_value(value["spec"].clone())
                .map_err(|error| invalid(error.to_string()))
        })
        .transpose()?;
    if let Some(old) = &old {
        admit(
            state,
            principal,
            &org,
            action,
            schedule_entity(&org, &project, &name, old),
        )
        .await?;
    }
    if old
        .as_ref()
        .is_none_or(|old| old.target.agent != typed.target.agent)
    {
        admit(
            state,
            principal,
            &org,
            action,
            schedule_entity(&org, &project, &name, &typed),
        )
        .await?;
    }
    // Authorize before acquiring a pooled lock connection; the UID/spec
    // re-read below binds this decision without rejecting controller-only writes.
    let target_changed = old.as_ref().is_none_or(|old| {
        old.target.agent != typed.target.agent
            || old.target.operation != typed.target.operation
            || old.target.endpoint.as_deref().unwrap_or("stable")
                != typed.target.endpoint.as_deref().unwrap_or("stable")
    });
    if target_changed {
        state
            .admission()
            .authorize_operation(
                principal,
                &org,
                &project,
                &typed.target.agent,
                &typed.target.operation,
            )
            .await?;
    }
    // The stores a schedule names are held by every task it fires, with no
    // principal asking to attach them then (SPEC-0004). So whoever writes
    // the list is asked now: each store must exist, belong to the project,
    // and be theirs to attach with that access.
    if !typed.memory.is_empty() && old.as_ref().is_none_or(|old| old.memory != typed.memory) {
        daimyo_types::memory::validate_declared(&typed.memory)
            .map_err(|error| invalid(error.to_string()))?;
        daimyo_engine::memory::authorize_attachments(
            &state.engine,
            principal,
            &org,
            &project,
            &daimyo_types::memory::declared_attachments(&typed.memory),
            None,
        )
        .await?;
    }
    let mut lock = write_lock(state, &org, &project, None).await?;
    let previous = store.get(&namespace, "Schedule", &name).await?;
    if !same_admitted_schedule(observed.as_ref(), previous.as_ref()) {
        return Err(conflict(
            "schedule changed during admission; retry the request",
        ));
    }
    if let Some(previous) = &previous {
        owned(store, previous)?;
        if previous["spec"]["project"].as_str() != Some(project.as_str()) {
            return Err(conflict("schedule belongs to a different project"));
        }
        if !previous["metadata"]["deletionTimestamp"].is_null() {
            return Err(conflict("schedule is being deleted"));
        }
    }
    let typed = schedule_spec(spec, previous.as_ref(), &project, &name, patch)?;
    let conditions = daimyo_config::validate_schedule_resource(&name, &typed);
    if !conditions.is_empty() {
        return Err(
            invalid("schedule spec failed validation").with_extra("errors", json!(conditions))
        );
    }
    let project_cr = store
        .get(&namespace, "Project", project.as_str())
        .await?
        .ok_or_else(|| not_found("project", &project))?;
    if !project_cr["metadata"]["deletionTimestamp"].is_null() {
        return Err(conflict("project is being deleted"));
    }
    let agent = store
        .get(&namespace, "Agent", typed.target.agent.as_str())
        .await?
        .ok_or_else(|| not_found("agent", &typed.target.agent))?;
    if agent["spec"]["project"].as_str() != Some(project.as_str()) {
        return Err(invalid("target agent belongs to a different project"));
    }
    if !agent["metadata"]["deletionTimestamp"].is_null() {
        return Err(conflict("target agent is being deleted"));
    }
    if agent["spec"]["schedules"]
        .as_array()
        .is_some_and(|entries| {
            entries
                .iter()
                .any(|entry| entry["name"].as_str() == Some(&name))
        })
    {
        return Err(conflict(
            "name is already a nested schedule of the target agent",
        ));
    }
    let collision: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schedules WHERE org_id = $1 AND name = $2 AND ((source = 'spec' AND kind = 'agent' AND owner = $3) OR (source = 'resource' AND $5::text IS NOT NULL AND (project <> $4 OR resource_uid IS DISTINCT FROM $5))))")
        .bind(org.as_str()).bind(&name).bind(typed.target.agent.as_str()).bind(project.as_str())
        .bind(previous.as_ref().and_then(|v| v["metadata"]["uid"].as_str()))
        .fetch_one(&mut *lock).await.map_err(|error| unavailable_store(error.into()))?;
    if collision {
        return Err(conflict("schedule name is already in use"));
    }
    let agent_row = daimyo_store::agents::get(&mut lock, org.as_str(), typed.target.agent.as_str())
        .await
        .map_err(unavailable_store)?
        .ok_or_else(|| not_found("agent", &typed.target.agent))?;
    if agent_row.project != project.as_str() {
        return Err(invalid("target agent belongs to a different project"));
    }
    let revisions = daimyo_config::resolve_endpoint_candidates(
        &mut lock,
        org.as_str(),
        typed.target.agent.as_str(),
        typed.target.endpoint.as_deref().unwrap_or("stable"),
    )
    .await
    .map_err(|error| match error {
        daimyo_config::ResolveError::Store(error) => unavailable_store(error),
        error => invalid(error.to_string()),
    })?;
    for revision in revisions.into_iter().flatten() {
        let revision = daimyo_store::revisions::get(
            &mut lock,
            org.as_str(),
            typed.target.agent.as_str(),
            revision.as_str(),
        )
        .await
        .map_err(unavailable_store)?
        .ok_or_else(|| invalid("target revision is missing"))?;
        if !revision.ready
            || revision.retired_at.is_some()
            || !revision.compiled["operations"]
                .as_array()
                .is_some_and(|operations| {
                    operations.iter().any(|operation| {
                        operation["name"].as_str() == Some(typed.target.operation.as_str())
                    })
                })
        {
            return Err(invalid(
                "target operation is not ready on every selectable endpoint revision",
            ));
        }
    }
    let mut doc = document(
        store,
        &namespace,
        "Schedule",
        &name,
        serde_json::to_value(&typed).map_err(|error| invalid(error.to_string()))?,
    );
    doc["metadata"]["labels"]["daimyo.shdr.ch/org"] = json!(org);
    doc["metadata"]["labels"]["daimyo.shdr.ch/project"] = json!(project);
    let applied = store
        .apply(&namespace, "Schedule", &name, doc, previous.as_ref())
        .await?;
    let typed = serde_json::from_value(applied["spec"].clone())
        .map_err(|error| unavailable(format!("persisted schedule spec is invalid: {error}")))?;
    // Runtime state is read after persistence and is never written by API authoring.
    let runtime = sqlx::query_as::<_, daimyo_store::schedules::ScheduleRow>("SELECT * FROM schedules WHERE org_id = $1 AND name = $2 AND source = 'resource' AND resource_uid = $3")
        .bind(org.as_str()).bind(&name).bind(applied["metadata"]["uid"].as_str())
        .fetch_optional(&mut *lock).await.map_err(|error| unavailable_store(error.into()))?;
    super::schedules::ScheduleDoc::from_resource(org.as_str(), &name, &typed, runtime.as_ref())
}

pub(crate) async fn delete_schedule(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
    name: String,
) -> Result<(), Problem> {
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let store = store(state)?;
    let previous = store
        .get(&namespace, "Schedule", &name)
        .await?
        .ok_or_else(|| not_found("schedule", &name))?;
    let typed: daimyo_types::crd::ScheduleResourceSpec =
        serde_json::from_value(previous["spec"].clone())
            .map_err(|error| invalid(error.to_string()))?;
    admit(
        state,
        principal,
        &org,
        Action::ScheduleDelete,
        schedule_entity(&org, &project, &name, &typed),
    )
    .await?;
    let _lock = write_lock(state, &org, &project, None).await?;
    let current = store
        .get(&namespace, "Schedule", &name)
        .await?
        .ok_or_else(|| conflict("schedule disappeared during admission"))?;
    if !same_admitted_schedule(Some(&previous), Some(&current)) {
        return Err(conflict(
            "schedule changed during admission; retry the request",
        ));
    }
    owned(store, &current)?;
    if typed.project != project {
        return Err(conflict("schedule belongs to a different project"));
    }
    store.delete(&namespace, "Schedule", &name, &current).await
}

pub(crate) async fn create_project(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    name: ProjectName,
    description: Option<String>,
    idempotency_key: Option<String>,
) -> Result<Value, Problem> {
    admit(
        state,
        principal,
        &org,
        Action::ProjectCreate,
        Resource::Project {
            org: org.clone(),
            project: name.clone(),
        },
    )
    .await?;
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let identity = idempotency_key
        .map(|key| daimyo_config::content_hash(&json!({"principal":principal.sub(),"key":key})));
    let _lock = write_lock(state, &org, &name, identity.as_deref()).await?;
    let store = store(state)?;
    let spec = serde_json::to_value(ProjectSpec {
        description,
        quotas: None,
        budget: None,
    })
    .map_err(|e| invalid(e.to_string()))?;
    let previous = store.get(&namespace, "Project", name.as_str()).await?;
    let mut doc = document(store, &namespace, "Project", name.as_str(), spec.clone());
    doc["metadata"]["labels"]["daimyo.shdr.ch/org"] = json!(org);
    doc["metadata"]["labels"]["daimyo.shdr.ch/project"] = json!(name);
    let fingerprint = daimyo_config::content_hash(&spec);
    if let Some(identity) = &identity {
        for other in store.list(&namespace, "Project").await? {
            if other["metadata"]["annotations"]["daimyo.shdr.ch/idempotency-key"].as_str()
                == Some(identity.as_str())
                && other["metadata"]["name"].as_str() != Some(name.as_str())
            {
                return Err(Problem::new(ProblemKind::IdempotencyKeyReused));
            }
        }
    }
    if let Some(previous) = previous.as_ref() {
        owned(store, previous)?;
        if let Some(identity) = &identity
            && previous["metadata"]["annotations"]["daimyo.shdr.ch/idempotency-key"].as_str()
                == Some(identity)
        {
            if previous["metadata"]["annotations"]["daimyo.shdr.ch/idempotency-body"].as_str()
                != Some(&fingerprint)
            {
                return Err(Problem::new(ProblemKind::IdempotencyKeyReused));
            }
            return Ok(json!({"name":name,"description":spec["description"]}));
        }
        return Err(conflict("project already exists"));
    }
    if let Some(identity) = identity {
        doc["metadata"]["annotations"] = json!({"daimyo.shdr.ch/idempotency-key":identity,"daimyo.shdr.ch/idempotency-body":fingerprint});
    }
    store
        .apply(&namespace, "Project", name.as_str(), doc, None)
        .await?;
    Ok(json!({"name":name,"description":spec["description"]}))
}

/// RFC 7396 merge: null removes members, arrays replace rather than concatenate.
fn merge(target: &mut Value, patch: Value) {
    if let Value::Object(patch) = patch {
        if !target.is_object() {
            *target = json!({});
        }
        let target = target.as_object_mut().expect("object above");
        for (key, value) in patch {
            if value.is_null() {
                target.remove(&key);
            } else {
                merge(target.entry(key).or_insert(Value::Null), value);
            }
        }
    } else {
        *target = patch;
    }
}
// CRD structural schemas distinguish declared members from intentional free-form maps.
fn declared_property<'a>(schema: &'a Value, key: &str) -> Option<&'a Value> {
    if let Some(property) = schema["properties"].get(key) {
        return Some(property);
    }
    for combinator in ["anyOf", "oneOf", "allOf"] {
        if let Some(branches) = schema[combinator].as_array() {
            for branch in branches {
                if let Some(property) = declared_property(branch, key) {
                    return Some(property);
                }
            }
        }
    }
    None
}
fn declares_properties(schema: &Value) -> bool {
    schema["properties"].is_object()
        || ["anyOf", "oneOf", "allOf"].iter().any(|combinator| {
            schema[*combinator]
                .as_array()
                .is_some_and(|branches| branches.iter().any(declares_properties))
        })
}
fn reject_unknown(value: &Value, schema: &Value, path: &str) -> Result<(), Problem> {
    if schema["x-kubernetes-preserve-unknown-fields"] == true {
        return Ok(());
    }
    if let Some(object) = value.as_object() {
        if declares_properties(schema) {
            for (key, value) in object {
                if let Some(child) = declared_property(schema, key) {
                    reject_unknown(value, child, &format!("{path}.{key}"))?;
                } else if let Some(additional) =
                    schema.get("additionalProperties").filter(|s| s.is_object())
                {
                    reject_unknown(value, additional, &format!("{path}.{key}"))?;
                } else {
                    return Err(invalid(format!("unknown field {path}.{key}")));
                }
            }
        } else if let Some(additional) =
            schema.get("additionalProperties").filter(|s| s.is_object())
        {
            for (key, value) in object {
                reject_unknown(value, additional, &format!("{path}.{key}"))?;
            }
        }
    }
    if let Some(array) = value.as_array() {
        for value in array {
            reject_unknown(value, &schema["items"], path)?;
        }
    }
    Ok(())
}
async fn secret_refs(state: &ApiState, value: &Value, prefix: &str) -> Result<(), Problem> {
    let mut pending = vec![value];
    while let Some(value) = pending.pop() {
        match value {
            Value::Object(object) => {
                if let (Some(path), Some(key)) = (
                    object.get("path").and_then(Value::as_str),
                    object.get("key").and_then(Value::as_str),
                ) {
                    daimyo_types::crd::SecretRef {
                        path: path.to_owned(),
                        key: key.to_owned(),
                    }
                    .check_in_org(prefix)
                    .map_err(invalid)?;
                    tokio::time::timeout(
                        std::time::Duration::from_secs(10),
                        state.secrets.read(path, key),
                    )
                    .await
                    .map_err(|_| unavailable("org secret lookup timed out"))?
                    .map_err(|_| invalid("referenced org secret does not exist"))?;
                }
                pending.extend(object.values());
            }
            Value::Array(array) => pending.extend(array),
            _ => {}
        }
    }
    Ok(())
}
pub(crate) async fn write_agent(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    mut spec: Value,
    patch: bool,
) -> Result<Value, Problem> {
    let org_spec = state.org_spec(&org).await?;
    let namespace = &org_spec.namespaces.config;
    validate_namespace(namespace, &org)?;
    let store = store(state)?;
    let previous = store.get(namespace, "Agent", agent.as_str()).await?;
    let action = if previous.is_some() || patch {
        Action::AgentUpdate
    } else {
        Action::AgentCreate
    };
    admit(
        state,
        principal,
        &org,
        action,
        Resource::Agent {
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
        },
    )
    .await?;
    let mut lock = write_lock(state, &org, &project, None).await?;
    let current = store.get(namespace, "Agent", agent.as_str()).await?;
    if previous.is_some() != current.is_some() {
        return Err(conflict(
            "agent existence changed during admission; retry the request",
        ));
    }
    let previous = current;
    if let Some(previous) = previous.as_ref() {
        owned(store, previous)?;
        if previous["spec"]["project"].as_str() != Some(project.as_str()) {
            return Err(conflict("agent belongs to a different project"));
        }
    }
    if patch {
        let mut target = previous
            .as_ref()
            .ok_or_else(|| not_found("agent", &agent))?["spec"]
            .clone();
        merge(&mut target, spec);
        spec = target;
    }
    if !spec.is_object() {
        return Err(invalid("agent spec must be an object"));
    }
    if spec.get("project").is_none() {
        spec["project"] = json!(project);
    }
    if spec["project"].as_str() != Some(project.as_str()) {
        return Err(invalid("spec.project must match the route project"));
    }
    let crd = serde_json::to_value(Agent::crd()).map_err(|e| invalid(e.to_string()))?;
    reject_unknown(
        &spec,
        &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"],
        "spec",
    )?;
    let typed: AgentSpec =
        serde_json::from_value(spec.clone()).map_err(|e| invalid(e.to_string()))?;
    typed.resources.validate().map_err(invalid)?;
    if daimyo_config::is_platform_agent(agent.as_str()) {
        return Err(invalid(
            "agent name is reserved for a built-in platform agent",
        ));
    }
    let live_project = store
        .get(namespace, "Project", project.as_str())
        .await?
        .ok_or_else(|| not_found("project", &project))?;
    if !live_project["metadata"]["deletionTimestamp"].is_null() {
        return Err(conflict("project is being deleted"));
    }
    let mut allowed = std::collections::BTreeSet::new();
    for existing in store.list(namespace, "Agent").await? {
        if let Some(grants) = existing["spec"]["grants"].as_array() {
            for grant in grants {
                if let Some(models) = grant["model"]["models"].as_array() {
                    for model in models {
                        if let Some(model) = model.as_str() {
                            allowed.insert(model.to_owned());
                        }
                    }
                }
            }
        }
    }
    for grant in &typed.grants {
        if let Some(model) = &grant.model {
            if model.models.iter().any(|model| !allowed.contains(model)) {
                return Err(invalid("requested model is not granted in this org"));
            }
            if let Some(budget) = model.budget_usd
                && (!budget.is_finite()
                    || budget < 0.0
                    || org_spec
                        .budget
                        .monthly_usd
                        .is_some_and(|limit| budget > limit))
            {
                return Err(invalid("model budget exceeds the org budget or is invalid"));
            }
        }
    }
    secret_refs(state, &spec["grants"], &org_spec.secrets.openbao_path).await?;
    let mut conditions = validate_grant_secrets(&typed, &org_spec.secrets.openbao_path);
    if let Err(message) = validate_git_grants(
        &typed.grants,
        org_spec
            .git
            .as_ref()
            .map(|git| git.allowed_repos.as_slice())
            .unwrap_or(&[]),
    ) {
        conditions.push(daimyo_types::crd::Condition::new(
            "Ready",
            "False",
            daimyo_config::ConditionReason::GitGrantInvalid.as_str(),
            message,
        ));
    }
    if let Err(message) = daimyo_config::validate_kubernetes_grants(
        &typed.grants,
        org_spec
            .kubernetes
            .as_ref()
            .map(|kubernetes| kubernetes.service_accounts.as_slice())
            .unwrap_or(&[]),
    ) {
        conditions.push(daimyo_types::crd::Condition::new(
            "Ready",
            "False",
            daimyo_config::ConditionReason::KubernetesGrantInvalid.as_str(),
            message,
        ));
    }
    if let Err(message) = daimyo_config::validate_grant_names(&typed.grants) {
        conditions.push(daimyo_types::crd::Condition::new(
            "Ready",
            "False",
            daimyo_config::ConditionReason::GrantNameReserved.as_str(),
            message,
        ));
    }
    conditions.extend(validate_tunnel_grants(&typed));
    conditions.extend(daimyo_config::validate_agent_cel(&typed));
    conditions.extend(daimyo_config::validate_agent_schedules(
        &typed.schedules,
        true,
    ));
    let bundle = if let Some(config) = &typed.config {
        resolve_bundle_version_contents(
            state,
            store,
            &mut lock,
            &org,
            &org_spec,
            namespace,
            &config.bundle,
            config.version,
        )
        .await?
    } else {
        None
    };
    let schemas = store.schemas(namespace);
    let compiled_hash = match tokio::time::timeout(
        std::time::Duration::from_secs(10),
        compile_revision(
            &typed,
            bundle.as_ref(),
            schemas.as_ref(),
            &state.managed_harness_images,
            &org_spec.external_agents.allowed_hosts,
        ),
    )
    .await
    .map_err(|_| unavailable("agent compiler input lookup timed out"))?
    {
        Ok(compiled) => Some(compiled.content_hash),
        Err(errors) => {
            conditions.extend(errors);
            None
        }
    };
    if !conditions.is_empty() {
        return Err(invalid("agent spec failed compiler validation")
            .with_extra("errors", json!(conditions)));
    }
    let summary = serde::Deserialize::deserialize(&spec)
        .map_err(|e| unavailable(format!("invalid agent summary: {e}")))?;
    if !typed.schedules.is_empty() {
        let names: Vec<&str> = typed
            .schedules
            .iter()
            .map(|schedule| schedule.name.as_str())
            .collect();
        let collision: bool = sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM schedules WHERE org_id = $1 AND kind = 'agent' AND owner = $2 AND source = 'resource' AND name = ANY($3))")
            .bind(org.as_str()).bind(agent.as_str()).bind(&names).fetch_one(&mut *lock).await
            .map_err(|error| unavailable_store(error.into()))?;
        if collision
            || store
                .list(namespace, "Schedule")
                .await?
                .iter()
                .any(|schedule| {
                    schedule["spec"]["target"]["agent"].as_str() == Some(agent.as_str())
                        && schedule["metadata"]["name"]
                            .as_str()
                            .is_some_and(|name| names.contains(&name))
                })
        {
            return Err(conflict(
                "nested schedule name is already used by a standalone Schedule",
            ));
        }
    }
    let mut doc = document(store, namespace, "Agent", agent.as_str(), spec);
    doc["metadata"]["labels"]["daimyo.shdr.ch/org"] = json!(org);
    doc["metadata"]["labels"]["daimyo.shdr.ch/project"] = json!(project);
    doc["metadata"]["labels"]["daimyo.shdr.ch/agent"] = json!(agent);
    let applied = store
        .apply(namespace, "Agent", agent.as_str(), doc, previous.as_ref())
        .await?;
    let labels = metadata_labels(&applied)?;
    drop(lock);
    agent_view(state, &org, project, agent, labels, summary, compiled_hash).await
}

fn metadata_labels(object: &Value) -> Result<BTreeMap<String, String>, Problem> {
    object["metadata"].get("labels").map_or_else(
        || Ok(BTreeMap::new()),
        |labels| serde_json::from_value(labels.clone()).map_err(|e| unavailable(e.to_string())),
    )
}

async fn agent_view(
    state: &ApiState,
    org: &OrgName,
    project: ProjectName,
    agent: AgentName,
    labels: BTreeMap<String, String>,
    mut summary: crate::dto::AgentSpecSummary,
    compiled_revision_hash: Option<String>,
) -> Result<Value, Problem> {
    let revisions = crate::state::agent_revisions(state.store(), org, agent.as_str()).await?;
    let endpoints = crate::state::agent_endpoints(state.store(), org, agent.as_str()).await?;
    let operations =
        crate::state::agent_operations(state.store(), org, agent.as_str(), &endpoints).await?;
    serde_json::to_value(AgentView {
        name: agent,
        project,
        model: summary.take_model(),
        trust: summary.trust,
        calls: summary.calls,
        grants: summary.grants,
        description: summary.description,
        labels,
        sessions: summary.sessions,
        revisions,
        endpoints,
        operations,
        compiled_revision_hash,
    })
    .map_err(|e| unavailable(e.to_string()))
}
pub(crate) async fn delete_agent(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
) -> Result<Value, Problem> {
    admit(
        state,
        principal,
        &org,
        Action::AgentDelete,
        Resource::Agent {
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
        },
    )
    .await?;
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let store = store(state)?;
    let previous = store.get(&namespace, "Agent", agent.as_str()).await?;
    if let Some(previous) = &previous {
        owned(store, previous)?;
        if previous["spec"]["project"].as_str() != Some(project.as_str()) {
            return Err(conflict("agent belongs to a different project"));
        }
    }
    let labels = previous
        .as_ref()
        .map(metadata_labels)
        .transpose()?
        .unwrap_or_default();
    let summary = previous
        .as_ref()
        .map_or_else(
            || Ok(crate::dto::AgentSpecSummary::default()),
            |doc| serde::Deserialize::deserialize(&doc["spec"]),
        )
        .map_err(|e| unavailable(format!("invalid agent summary: {e}")))?;
    let snapshot = agent_view(state, &org, project, agent.clone(), labels, summary, None).await?;
    if let Some(previous) = &previous {
        store
            .delete(&namespace, "Agent", agent.as_str(), previous)
            .await?;
    }
    Ok(snapshot)
}
pub(crate) async fn delete_project(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
) -> Result<Value, Problem> {
    admit(
        state,
        principal,
        &org,
        Action::ProjectDelete,
        Resource::Project {
            org: org.clone(),
            project: project.clone(),
        },
    )
    .await?;
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let _lock = write_lock(state, &org, &project, None).await?;
    let store = store(state)?;
    if let Some(previous) = store.get(&namespace, "Project", project.as_str()).await? {
        owned(store, &previous)?;
        if store
            .list(&namespace, "Agent")
            .await?
            .iter()
            .any(|v| v["spec"]["project"].as_str() == Some(project.as_str()))
        {
            return Err(conflict("project is not empty"));
        }
        store
            .delete(&namespace, "Project", project.as_str(), &previous)
            .await?;
    }
    Ok(json!({"deleted":true}))
}

pub(crate) async fn write_workflow(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
    workflow: String,
    mut spec: Value,
) -> Result<Value, Problem> {
    if !is_dns_label(&workflow) {
        return Err(invalid(format!(
            "workflow name {workflow:?} must be a lowercase DNS label"
        )));
    }
    let org_spec = state.org_spec(&org).await?;
    let namespace = &org_spec.namespaces.config;
    validate_namespace(namespace, &org)?;
    let store = store(state)?;
    let previous = store.get(namespace, "Workflow", &workflow).await?;
    let action = if previous.is_some() {
        Action::WorkflowUpdate
    } else {
        Action::WorkflowCreate
    };
    admit(
        state,
        principal,
        &org,
        action,
        Resource::Workflow {
            org: org.clone(),
            project: project.clone(),
            workflow: workflow.clone(),
        },
    )
    .await?;
    let _lock = write_lock(state, &org, &project, None).await?;
    let current = store.get(namespace, "Workflow", &workflow).await?;
    if previous.is_some() != current.is_some() {
        return Err(conflict(
            "workflow existence changed during admission; retry the request",
        ));
    }
    let previous = current;
    if let Some(previous) = previous.as_ref() {
        owned(store, previous)?;
        if previous["spec"]["project"].as_str() != Some(project.as_str()) {
            return Err(conflict("workflow belongs to a different project"));
        }
        if !previous["metadata"]["deletionTimestamp"].is_null() {
            return Err(conflict("workflow is being deleted"));
        }
    }
    if !spec.is_object() {
        return Err(invalid("workflow spec must be an object"));
    }
    if spec.get("project").is_none() {
        spec["project"] = json!(project);
    }
    if spec["project"].as_str() != Some(project.as_str()) {
        return Err(invalid("spec.project must match the route project"));
    }
    let crd = serde_json::to_value(Workflow::crd()).map_err(|e| invalid(e.to_string()))?;
    reject_unknown(
        &spec,
        &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"],
        "spec",
    )?;
    let typed: WorkflowSpec =
        serde_json::from_value(spec.clone()).map_err(|e| invalid(e.to_string()))?;
    if !typed.grants.is_empty() {
        secret_refs(state, &spec["grants"], &org_spec.secrets.openbao_path).await?;
    }
    let live_project = store
        .get(namespace, "Project", project.as_str())
        .await?
        .ok_or_else(|| not_found("project", &project))?;
    if !live_project["metadata"]["deletionTimestamp"].is_null() {
        return Err(conflict("project is being deleted"));
    }
    let schemas = store.schemas(namespace);
    let (mut resolved, mut conditions) = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        daimyo_config::resolve_workflow_forms(&typed, schemas.as_ref()),
    )
    .await
    .map_err(|_| unavailable("workflow form lookup timed out"))?;
    if let Some(script) = resolved.script.as_mut()
        && let daimyo_types::crd::ScriptSource::ConfigMap(reference) = &script.source
    {
        let cm_name = &reference.config_map;
        let key = &reference.key;
        match tokio::time::timeout(
            std::time::Duration::from_secs(10),
            schemas.resolve_text(cm_name, key),
        )
        .await
        .map_err(|_| unavailable("workflow script lookup timed out"))?
        {
            Ok(Some(code)) => script.source = daimyo_types::crd::ScriptSource::Code { code },
            Ok(None) | Err(_) => conditions.push(daimyo_types::crd::Condition::new(
                "Ready",
                "False",
                daimyo_config::reason::SCHEMA_REF_MISSING,
                format!("script source configmap://{cm_name}/{key} does not exist"),
            )),
        }
    }
    conditions.splice(0..0, daimyo_config::validate_workflow(&resolved));
    conditions.extend(daimyo_config::validate_agent_schedules(
        &typed.schedules,
        false,
    ));
    if !conditions.is_empty() {
        return Err(
            invalid("workflow spec failed validation").with_extra("errors", json!(conditions))
        );
    }
    let mut doc = document(store, namespace, "Workflow", &workflow, spec);
    doc["metadata"]["labels"]["daimyo.shdr.ch/org"] = json!(org);
    doc["metadata"]["labels"]["daimyo.shdr.ch/project"] = json!(project);
    doc["metadata"]["labels"]["daimyo.shdr.ch/workflow"] = json!(workflow);
    let applied = store
        .apply(namespace, "Workflow", &workflow, doc, previous.as_ref())
        .await?;
    let labels = metadata_labels(&applied)?;
    Ok(json!({
        "name": workflow,
        "project": project,
        "mode": if typed.script.is_some() { "script" } else { "graph" },
        "labels": labels,
    }))
}

pub(crate) async fn delete_workflow(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    project: ProjectName,
    workflow: String,
) -> Result<Value, Problem> {
    if !is_dns_label(&workflow) {
        return Err(invalid(format!(
            "workflow name {workflow:?} must be a lowercase DNS label"
        )));
    }
    admit(
        state,
        principal,
        &org,
        Action::WorkflowDelete,
        Resource::Workflow {
            org: org.clone(),
            project: project.clone(),
            workflow: workflow.clone(),
        },
    )
    .await?;
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let _lock = write_lock(state, &org, &project, None).await?;
    let store = store(state)?;
    if let Some(previous) = store.get(&namespace, "Workflow", &workflow).await? {
        owned(store, &previous)?;
        if previous["spec"]["project"].as_str() != Some(project.as_str()) {
            return Err(conflict("workflow belongs to a different project"));
        }
        store
            .delete(&namespace, "Workflow", &workflow, &previous)
            .await?;
    }
    Ok(json!({
        "deleted": true,
        "name": workflow,
        "project": project,
    }))
}

/// Resolves the JSON contents of one pinned `ConfigBundle` version for
/// agent-admission compilation, supporting both inline `contents` and
/// S3-backed `storage` references.
#[allow(clippy::too_many_arguments)]
async fn resolve_bundle_version_contents(
    state: &ApiState,
    store: &dyn ManagedCrStore,
    conn: &mut sqlx::PgConnection,
    org: &OrgName,
    org_spec: &daimyo_types::crd::OrgSpec,
    namespace: &str,
    bundle_name: &str,
    version: u32,
) -> Result<Option<Value>, Problem> {
    let Some(doc) = store.get(namespace, "ConfigBundle", bundle_name).await? else {
        return Ok(None);
    };
    let spec: ConfigBundleSpec = serde_json::from_value(doc["spec"].clone())
        .map_err(|e| unavailable(format!("live ConfigBundle spec is invalid: {e}")))?;
    let Some(entry) = spec.versions.iter().find(|v| v.version == version) else {
        return Ok(None);
    };
    if let Some(contents) = &entry.contents {
        return Ok(Some(contents.0.clone()));
    }
    let Some(storage) = &entry.storage else {
        return Ok(None);
    };
    if let Some(mirrored) = daimyo_store::config_bundles::get(
        conn,
        org.as_str(),
        bundle_name,
        i32::try_from(version).unwrap_or(i32::MAX),
    )
    .await
    .map_err(unavailable_store)?
        && daimyo_config::content_hash(&mirrored.contents) == storage.sha256
    {
        return Ok(Some(mirrored.contents));
    }
    let Some(archive) = state.engine.archive.as_deref() else {
        return Ok(None);
    };
    if org_spec.storage.bucket.is_empty() {
        return Ok(None);
    }
    let contents = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        daimyo_config::read_bundle_from_storage(
            archive.stores(),
            &org_spec.storage.bucket,
            bundle_name,
            storage,
        ),
    )
    .await
    .map_err(|_| unavailable("config bundle storage lookup timed out"))?
    .map_err(|error| unavailable(format!("config bundle storage lookup failed: {error}")))?;
    Ok(Some(contents))
}

/// Validates a full `ConfigBundleSpec` and enforces the append-only invariant
/// against any existing live bundle versions.
///
/// Existing versions may migrate between inline `contents` and S3 `storage`
/// references without violating immutability as long as their canonical
/// SHA-256 content hash is identical.
fn validate_bundle_spec(
    bundle: &str,
    spec: &ConfigBundleSpec,
    existing: Option<&ConfigBundleSpec>,
) -> Result<u32, Problem> {
    if spec.versions.is_empty() {
        return Err(invalid("bundle spec.versions must be non-empty"));
    }
    let mut prev_version = 0u32;
    let mut submitted = std::collections::BTreeMap::new();
    for entry in &spec.versions {
        if entry.version == 0 {
            return Err(invalid("bundle version numbers must start at 1"));
        }
        if entry.version <= prev_version {
            return Err(invalid(
                "bundle spec.versions must be strictly increasing by version",
            ));
        }
        let hash = match (&entry.contents, &entry.storage) {
            (Some(contents), None) => {
                if !contents.0.is_object() {
                    return Err(invalid(format!(
                        "bundle version {} contents must be a JSON object",
                        entry.version
                    )));
                }
                daimyo_config::content_hash(&contents.0)
            }
            (None, Some(storage)) => {
                daimyo_config::validate_bundle_storage_ref(bundle, storage).map_err(invalid)?;
                storage.sha256.clone()
            }
            _ => {
                return Err(invalid(format!(
                    "bundle version {} must specify exactly one of \"contents\" or \"storage\"",
                    entry.version
                )));
            }
        };
        prev_version = entry.version;
        submitted.insert(entry.version, hash);
    }
    if let Some(existing) = existing {
        for old in &existing.versions {
            let Some(new_hash) = submitted.get(&old.version) else {
                return Err(conflict(format!(
                    "config bundle is append-only: existing version {} cannot be removed",
                    old.version
                )));
            };
            let Some(old_hash) = daimyo_config::bundle_version_hash(old) else {
                return Err(unavailable(format!(
                    "live ConfigBundle version {} has neither contents nor storage",
                    old.version
                )));
            };
            if old_hash != *new_hash {
                return Err(conflict(format!(
                    "config bundle is append-only: existing version {} cannot be modified",
                    old.version
                )));
            }
        }
    }
    Ok(prev_version)
}

/// Whether `next` converts at least one existing inline version to a `storage`
/// reference (with the same version count).
fn migrates_inline_to_storage(existing: &ConfigBundleSpec, next: &ConfigBundleSpec) -> bool {
    existing.versions.iter().any(|old| {
        old.contents.is_some()
            && next
                .versions
                .iter()
                .find(|entry| entry.version == old.version)
                .is_some_and(|entry| entry.storage.is_some())
    })
}

/// Summary of a ConfigBundle returned by `GET /v1/orgs/{org}/bundles/{bundle}`.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BundleView {
    /// ConfigBundle name.
    pub name: String,
    /// Highest version number present in the bundle (0 when empty).
    pub latest_version: u32,
    /// Sorted list of all version numbers present in the bundle.
    pub versions: Vec<u32>,
    /// Sorted list of `<name>` directories containing `skills/<name>/SKILL.md` in `latestVersion`.
    pub skills: Vec<String>,
}

impl BundleView {
    fn from_versions(name: String, entries: &[BundleVersion]) -> Self {
        let mut versions: Vec<u32> = entries.iter().map(|entry| entry.version).collect();
        versions.sort_unstable();
        versions.dedup();
        let latest = entries.iter().max_by_key(|entry| entry.version);
        let latest_version = latest.map_or(0, |entry| entry.version);
        let skills = latest.map_or_else(Vec::new, daimyo_config::bundle_version_skills);
        Self {
            name,
            latest_version,
            versions,
            skills,
        }
    }
}

pub(crate) async fn read_bundle(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    bundle: String,
) -> Result<BundleView, Problem> {
    if !is_dns_label(&bundle) {
        return Err(invalid(format!(
            "bundle name {bundle:?} must be a lowercase DNS label"
        )));
    }
    admit(
        state,
        principal,
        &org,
        Action::BundleRead,
        Resource::Bundle {
            org: org.clone(),
            bundle: bundle.clone(),
        },
    )
    .await?;
    if let Some(managed) = state.managed_store.as_deref() {
        let namespace = state.org_spec(&org).await?.namespaces.config;
        validate_namespace(&namespace, &org)?;
        let Some(doc) = managed.get(&namespace, "ConfigBundle", &bundle).await? else {
            return Err(not_found("bundle", &bundle));
        };
        let spec: ConfigBundleSpec = serde_json::from_value(doc["spec"].clone())
            .map_err(|e| unavailable(format!("live ConfigBundle spec is invalid: {e}")))?;
        let mut view = BundleView::from_versions(bundle.clone(), &spec.versions);
        // Hand-authored IaC storage refs may omit the cached `skills` summary;
        // enrich from the Postgres mirror when present without hitting S3.
        if view.skills.is_empty()
            && spec
                .versions
                .iter()
                .max_by_key(|entry| entry.version)
                .is_some_and(|entry| entry.storage.is_some())
            && let Ok(mut tx) = state.store().org_tx(&org).await
            && let Ok(Some(row)) = daimyo_store::config_bundles::get(
                &mut tx,
                org.as_str(),
                &bundle,
                i32::try_from(view.latest_version).unwrap_or(i32::MAX),
            )
            .await
        {
            view.skills = daimyo_config::extract_bundle_skills(&row.contents);
        }
        return Ok(view);
    }
    let mut tx = state
        .store()
        .org_tx(&org)
        .await
        .map_err(unavailable_store)?;
    let rows = daimyo_store::config_bundles::list_versions(&mut tx, org.as_str(), &bundle)
        .await
        .map_err(unavailable_store)?;
    if rows.is_empty() {
        return Err(not_found("bundle", &bundle));
    }
    let versions: Vec<BundleVersion> = rows
        .into_iter()
        .map(|row| {
            let version = u32::try_from(row.version).map_err(|_| {
                unavailable(format!(
                    "stored ConfigBundle version {} is invalid",
                    row.version
                ))
            })?;
            Ok(BundleVersion::inline(version, FreeformJson(row.contents)))
        })
        .collect::<Result<_, Problem>>()?;
    Ok(BundleView::from_versions(bundle, &versions))
}

pub(crate) async fn write_bundle(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    bundle: String,
    body: Value,
) -> Result<Value, Problem> {
    if !is_dns_label(&bundle) {
        return Err(invalid(format!(
            "bundle name {bundle:?} must be a lowercase DNS label"
        )));
    }
    let org_spec = state.org_spec(&org).await?;
    let namespace = &org_spec.namespaces.config;
    validate_namespace(namespace, &org)?;
    let store = store(state)?;
    let previous = store.get(namespace, "ConfigBundle", &bundle).await?;
    let action = if previous.is_some() {
        Action::BundleUpdate
    } else {
        Action::BundleCreate
    };
    admit(
        state,
        principal,
        &org,
        action,
        Resource::Bundle {
            org: org.clone(),
            bundle: bundle.clone(),
        },
    )
    .await?;
    let _lock = write_lock_org(state, &org, &format!("bundle:{bundle}")).await?;
    let current = store.get(namespace, "ConfigBundle", &bundle).await?;
    if previous.is_some() != current.is_some() {
        return Err(conflict(
            "config bundle existence changed during admission; retry the request",
        ));
    }
    let previous = current;
    if let Some(previous) = previous.as_ref() {
        owned(store, previous)?;
        if !previous["metadata"]["deletionTimestamp"].is_null() {
            return Err(conflict("config bundle is being deleted"));
        }
    }
    let existing: Option<ConfigBundleSpec> = previous
        .as_ref()
        .map(|doc| {
            serde_json::from_value(doc["spec"].clone())
                .map_err(|e| unavailable(format!("live ConfigBundle spec is invalid: {e}")))
        })
        .transpose()?;
    let Some(obj) = body.as_object() else {
        return Err(invalid("config bundle body must be a JSON object"));
    };
    let has_versions = obj.contains_key("versions");
    let has_contents = obj.contains_key("contents");
    if has_versions == has_contents {
        return Err(invalid(
            "config bundle body must specify either \"versions\" or \"contents\"",
        ));
    }
    let (spec_to_apply, version, unchanged) = if has_contents {
        if obj.len() != 1 {
            return Err(invalid(
                "publish body must contain only the \"contents\" field",
            ));
        }
        let contents = obj["contents"].clone();
        if !contents.is_object() {
            return Err(invalid("bundle contents must be a JSON object"));
        }
        let mut versions = existing.map_or_else(Vec::new, |spec| spec.versions);
        let new_hash = daimyo_config::content_hash(&contents);
        let latest = versions.iter().max_by_key(|entry| entry.version);
        if let Some(last) = latest
            && daimyo_config::bundle_version_hash(last).as_deref() == Some(new_hash.as_str())
        {
            return Ok(json!({
                "name": bundle,
                "version": last.version,
                "unchanged": true,
            }));
        }
        let next_version = match latest {
            Some(last) => last
                .version
                .checked_add(1)
                .ok_or_else(|| conflict("config bundle version overflow"))?,
            None => 1,
        };
        if let Some(archive) = state.engine.archive.as_deref()
            && !org_spec.storage.bucket.is_empty()
        {
            // Transparently offload any pre-existing inline versions to S3 so
            // existing bundles shrink below etcd's 1.5 MiB object limit on the
            // next publish without manual CRD intervention.
            for entry in &mut versions {
                if let Some(inline) = entry.contents.take() {
                    let storage = tokio::time::timeout(
                        std::time::Duration::from_secs(15),
                        daimyo_config::write_bundle_to_storage(
                            archive.stores(),
                            &org_spec.storage.bucket,
                            &bundle,
                            &inline.0,
                        ),
                    )
                    .await
                    .map_err(|_| unavailable("config bundle storage upload timed out"))?
                    .map_err(|error| {
                        unavailable(format!("bundle storage upload failed: {error}"))
                    })?;
                    entry.storage = Some(storage);
                }
            }
            let storage = tokio::time::timeout(
                std::time::Duration::from_secs(15),
                daimyo_config::write_bundle_to_storage(
                    archive.stores(),
                    &org_spec.storage.bucket,
                    &bundle,
                    &contents,
                ),
            )
            .await
            .map_err(|_| unavailable("config bundle storage upload timed out"))?
            .map_err(|error| unavailable(format!("bundle storage upload failed: {error}")))?;
            versions.push(BundleVersion::stored(next_version, storage));
        } else {
            versions.push(BundleVersion::inline(next_version, FreeformJson(contents)));
        }
        let spec = serde_json::to_value(ConfigBundleSpec { versions })
            .map_err(|e| invalid(e.to_string()))?;
        (spec, next_version, false)
    } else {
        let crd = serde_json::to_value(ConfigBundle::crd()).map_err(|e| invalid(e.to_string()))?;
        reject_unknown(
            &body,
            &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"],
            "spec",
        )?;
        let typed: ConfigBundleSpec =
            serde_json::from_value(body.clone()).map_err(|e| invalid(e.to_string()))?;
        let latest = validate_bundle_spec(&bundle, &typed, existing.as_ref())?;
        if existing.as_ref().is_some_and(|old| {
            old.versions.len() == typed.versions.len() && !migrates_inline_to_storage(old, &typed)
        }) {
            return Ok(json!({
                "name": bundle,
                "version": latest,
                "unchanged": true,
            }));
        }
        if let Some(archive) = state.engine.archive.as_deref()
            && !org_spec.storage.bucket.is_empty()
        {
            for entry in &typed.versions {
                let Some(storage) = &entry.storage else {
                    continue;
                };
                let already_present = existing.as_ref().is_some_and(|old| {
                    old.versions.iter().any(|prev| {
                        prev.version == entry.version && prev.storage.as_ref() == Some(storage)
                    })
                });
                if already_present {
                    continue;
                }
                tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    daimyo_config::read_bundle_from_storage(
                        archive.stores(),
                        &org_spec.storage.bucket,
                        &bundle,
                        storage,
                    ),
                )
                .await
                .map_err(|_| unavailable("config bundle storage verification timed out"))?
                .map_err(invalid)?;
            }
        }
        (body, latest, false)
    };
    let mut doc = document(store, namespace, "ConfigBundle", &bundle, spec_to_apply);
    doc["metadata"]["labels"]["daimyo.shdr.ch/org"] = json!(org);
    store
        .apply(namespace, "ConfigBundle", &bundle, doc, previous.as_ref())
        .await?;
    Ok(json!({
        "name": bundle,
        "version": version,
        "unchanged": unchanged,
    }))
}

pub(crate) async fn delete_bundle(
    state: &ApiState,
    principal: &Principal,
    org: OrgName,
    bundle: String,
) -> Result<Value, Problem> {
    if !is_dns_label(&bundle) {
        return Err(invalid(format!(
            "bundle name {bundle:?} must be a lowercase DNS label"
        )));
    }
    admit(
        state,
        principal,
        &org,
        Action::BundleDelete,
        Resource::Bundle {
            org: org.clone(),
            bundle: bundle.clone(),
        },
    )
    .await?;
    let namespace = state.org_spec(&org).await?.namespaces.config;
    validate_namespace(&namespace, &org)?;
    let _lock = write_lock_org(state, &org, &format!("bundle:{bundle}")).await?;
    let store = store(state)?;
    if let Some(previous) = store.get(&namespace, "ConfigBundle", &bundle).await? {
        owned(store, &previous)?;
        store
            .delete(&namespace, "ConfigBundle", &bundle, &previous)
            .await?;
    }
    Ok(json!({
        "deleted": true,
        "name": bundle,
    }))
}

/// Organization and optional resource names addressed by managed write routes.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct ManagedPath {
    /// Organization owning the configuration namespace.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project addressed by a project or agent route.
    #[param(value_type = Option<String>)]
    pub project: Option<ProjectName>,
    /// Agent addressed by an agent route.
    #[param(value_type = Option<String>)]
    pub agent: Option<AgentName>,
    /// Schedule addressed by a schedule route.
    pub name: Option<String>,
    /// Workflow addressed by a workflow route.
    pub workflow: Option<String>,
    /// ConfigBundle addressed by a bundle route.
    pub bundle: Option<String>,
}
/// Complete standalone schedule definition. PATCH applies an RFC 7396 merge patch.
#[derive(utoipa::ToSchema)]
pub struct ScheduleSpecDoc {
    /// Existing agent operation to invoke.
    pub target: ScheduleWriteTargetDoc,
    /// Five-field cron expression.
    pub cron: String,
    /// IANA timezone, default UTC.
    pub timezone: Option<String>,
    /// Plain JSON object; scheduledAt is supplied by the engine.
    pub input: Option<serde_json::Map<String, Value>>,
    /// Overlap policy, default skip.
    pub overlap: Option<ScheduleOverlapDoc>,
    /// Jitter duration, at most one hour.
    pub jitter: Option<String>,
}

/// Behavior when the previous scheduled run is still active.
#[derive(serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ScheduleOverlapDoc {
    /// Skip this occurrence while the preceding run is active.
    Skip,
    /// Admit concurrent occurrences.
    Allow,
}

/// Target of a standalone agent schedule.
#[derive(utoipa::ToSchema)]
pub struct ScheduleWriteTargetDoc {
    /// Target agent name.
    pub agent: String,
    /// Target operation name.
    pub operation: String,
    /// Endpoint, default stable.
    pub endpoint: Option<String>,
}

fn schedule_response(result: Result<super::schedules::ScheduleDoc, Problem>) -> Response {
    match result {
        Ok(doc) => (StatusCode::ACCEPTED, Json(doc)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Creates or replaces an API-managed standalone schedule.
#[utoipa::path(put, path="/v1/orgs/{org}/projects/{project}/schedules/{name}", params(("org" = String, Path), ("project" = String, Path), ("name" = String, Path)), request_body=ScheduleSpecDoc, responses((status=202, body=super::schedules::ScheduleDoc), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn put_schedule(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    crate::extract::Json(spec): crate::extract::Json<Value>,
) -> Response {
    schedule_response(
        write_schedule(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.name.expect("route schedule"),
            spec,
            false,
        )
        .await,
    )
}

/// Applies an RFC 7396 merge patch to the live schedule definition.
#[utoipa::path(patch, path="/v1/orgs/{org}/projects/{project}/schedules/{name}", params(("org" = String, Path), ("project" = String, Path), ("name" = String, Path)), request_body=Value, responses((status=202, body=super::schedules::ScheduleDoc), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn patch_schedule(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    crate::extract::Json(spec): crate::extract::Json<Value>,
) -> Response {
    schedule_response(
        write_schedule(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.name.expect("route schedule"),
            spec,
            true,
        )
        .await,
    )
}

/// Deletes an API-managed schedule; controller reconciliation removes its runtime row.
#[utoipa::path(delete, path="/v1/orgs/{org}/projects/{project}/schedules/{name}", params(("org" = String, Path), ("project" = String, Path), ("name" = String, Path)), responses((status=204), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn remove_schedule(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
) -> Response {
    match delete_schedule(
        &state,
        &principal,
        path.org,
        path.project.expect("route project"),
        path.name.expect("route schedule"),
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Request to create an API-managed project.
#[derive(serde::Deserialize, utoipa::ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateProjectRequest {
    /// DNS-label project name.
    #[schema(value_type = String)]
    pub name: ProjectName,
    /// Optional human-readable project description.
    pub description: Option<String>,
}
fn response(result: Result<Value, Problem>) -> Response {
    match result {
        Ok(value) => (StatusCode::ACCEPTED, Json(value)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}
/// Creates an API-managed project in the org's configuration namespace.
#[utoipa::path(post, path="/v1/orgs/{org}/projects", params(("org" = String, Path)), request_body=CreateProjectRequest, responses((status=202, body=Value), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn post_project(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    headers: HeaderMap,
    crate::extract::Json(body): crate::extract::Json<CreateProjectRequest>,
) -> Response {
    response(
        create_project(
            &state,
            &principal,
            path.org,
            body.name,
            body.description,
            headers
                .get("Idempotency-Key")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
        )
        .await,
    )
}
/// Deletes an API-managed project only when it has no live agents.
#[utoipa::path(delete, path="/v1/orgs/{org}/projects/{project}", params(("org" = String, Path), ("project" = String, Path)), responses((status=202, body=Value), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn remove_project(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
) -> Response {
    response(
        delete_project(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
        )
        .await,
    )
}
/// Creates or replaces the full spec of an API-managed agent.
#[utoipa::path(put, path="/v1/orgs/{org}/projects/{project}/agents/{agent}", params(("org" = String, Path), ("project" = String, Path), ("agent" = String, Path)), request_body=Value, responses((status=202, body=AgentView), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn put_agent(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    crate::extract::Json(spec): crate::extract::Json<Value>,
) -> Response {
    response(
        write_agent(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.agent.expect("route agent"),
            spec,
            false,
        )
        .await,
    )
}
/// Applies an RFC 7396 merge patch to an existing API-managed agent spec.
#[utoipa::path(patch, path="/v1/orgs/{org}/projects/{project}/agents/{agent}", params(("org" = String, Path), ("project" = String, Path), ("agent" = String, Path)), request_body=Value, responses((status=202, body=AgentView), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn patch_agent(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    crate::extract::Json(spec): crate::extract::Json<Value>,
) -> Response {
    response(
        write_agent(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.agent.expect("route agent"),
            spec,
            true,
        )
        .await,
    )
}
/// Deletes an API-managed agent and returns its pre-deletion view.
#[utoipa::path(delete, path="/v1/orgs/{org}/projects/{project}/agents/{agent}", params(("org" = String, Path), ("project" = String, Path), ("agent" = String, Path)), responses((status=202, body=AgentView), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn remove_agent(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
) -> Response {
    response(
        delete_agent(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.agent.expect("route agent"),
        )
        .await,
    )
}

/// The route supplies project when it is absent from the workflow spec.
pub struct WorkflowSpecDoc;
impl utoipa::ToSchema for WorkflowSpecDoc {}
impl utoipa::PartialSchema for WorkflowSpecDoc {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        let mut schema = super::swarms::inline_schema::<WorkflowSpec>();
        if let utoipa::openapi::schema::Schema::Object(obj) = &mut schema {
            obj.required.retain(|field| field != "project");
        }
        schema.into()
    }
}

/// Creates or replaces an API-managed workflow.
#[utoipa::path(put, path="/v1/orgs/{org}/projects/{project}/workflows/{workflow}", params(("org" = String, Path), ("project" = String, Path), ("workflow" = String, Path)), request_body=WorkflowSpecDoc, responses((status=202, body=Value), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn put_workflow(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    crate::extract::Json(spec): crate::extract::Json<Value>,
) -> Response {
    response(
        write_workflow(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.workflow.expect("route workflow"),
            spec,
        )
        .await,
    )
}

/// Deletes an API-managed workflow.
#[utoipa::path(delete, path="/v1/orgs/{org}/projects/{project}/workflows/{workflow}", params(("org" = String, Path), ("project" = String, Path), ("workflow" = String, Path)), responses((status=202, body=Value), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn remove_workflow(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
) -> Response {
    response(
        delete_workflow(
            &state,
            &principal,
            path.org,
            path.project.expect("route project"),
            path.workflow.expect("route workflow"),
        )
        .await,
    )
}

/// Reads a ConfigBundle's version summary and latest-version skills.
#[utoipa::path(get, path="/v1/orgs/{org}/bundles/{bundle}", params(("org" = String, Path), ("bundle" = String, Path)), responses((status=200, body=BundleView), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn get_bundle(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
) -> Response {
    match read_bundle(
        &state,
        &principal,
        path.org,
        path.bundle.expect("route bundle"),
    )
    .await
    {
        Ok(view) => (StatusCode::OK, Json(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Creates or appends to an API-managed ConfigBundle (accepts full `{ versions }` or idempotent `{ contents }`).
#[utoipa::path(put, path="/v1/orgs/{org}/bundles/{bundle}", params(("org" = String, Path), ("bundle" = String, Path)), request_body=Value, responses((status=202, body=Value), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn put_bundle(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
    crate::extract::Json(body): crate::extract::Json<Value>,
) -> Response {
    response(
        write_bundle(
            &state,
            &principal,
            path.org,
            path.bundle.expect("route bundle"),
            body,
        )
        .await,
    )
}

/// Deletes an API-managed ConfigBundle.
#[utoipa::path(delete, path="/v1/orgs/{org}/bundles/{bundle}", params(("org" = String, Path), ("bundle" = String, Path)), responses((status=202, body=Value), (status=401, body=crate::dto::ProblemDoc), (status=403, body=crate::dto::ProblemDoc), (status=404, body=crate::dto::ProblemDoc), (status=409, body=crate::dto::ProblemDoc), (status=422, body=crate::dto::ProblemDoc), (status=503, body=crate::dto::ProblemDoc)), security(("bearer"=[])))]
pub async fn remove_bundle(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<ManagedPath>,
) -> Response {
    response(
        delete_bundle(
            &state,
            &principal,
            path.org,
            path.bundle.expect("route bundle"),
        )
        .await,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use parking_lot::Mutex;

    #[tokio::test]
    async fn kube_create_and_replace_use_nonforcing_api_field_manager() {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = requests.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let captured = captured.clone();
            async move {
                let method = request.method().clone();
                let uri = request.uri().to_string();
                if method == http::Method::PATCH {
                    assert_eq!(
                        request.headers()[http::header::CONTENT_TYPE],
                        "application/apply-patch+yaml"
                    );
                }
                let body = request.into_body().collect().await.unwrap().to_bytes();
                let mut document: Value = serde_json::from_slice(&body).unwrap();
                captured.lock().push((method, uri, document.clone()));
                document["metadata"]["resourceVersion"] = json!("1");
                document["metadata"]["uid"] = json!("test-uid");
                Ok::<_, std::io::Error>(
                    http::Response::builder()
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(document.to_string())))
                        .unwrap(),
                )
            }
        });
        let client = kube::Client::new(service, "default");
        let store = KubeManagedCrStore::new(client, "test-install");
        let doc = document(
            &store,
            "org-acme",
            "Project",
            "research",
            json!({"description":"test"}),
        );
        let created = store
            .apply("org-acme", "Project", "research", doc.clone(), None)
            .await
            .unwrap();
        let mut replacement = doc;
        replacement["spec"]["description"] = json!("replacement");
        store
            .apply(
                "org-acme",
                "Project",
                "research",
                replacement,
                Some(&created),
            )
            .await
            .unwrap();
        let requests = requests.lock();
        assert_eq!(requests.len(), 3);
        assert_eq!(requests[0].0, http::Method::POST);
        assert_eq!(requests[1].0, http::Method::PATCH);
        assert_eq!(requests[2].0, http::Method::PATCH);
        for (_, uri, doc) in requests.iter() {
            assert!(uri.contains("fieldManager=daimyo-api"), "{uri}");
            assert!(!uri.contains("force=true"), "{uri}");
            assert_eq!(doc["metadata"]["labels"][MANAGED], "api");
            assert_eq!(doc["metadata"]["labels"][INSTANCE], "test-install");
        }
        assert_eq!(requests[1].2["metadata"]["resourceVersion"], "1");
        assert_eq!(requests[2].2["metadata"]["resourceVersion"], "1");
    }

    #[test]
    fn merge_patch_removes_members_and_replaces_arrays() {
        let mut target =
            json!({"description":"old","grants":[1],"resources":{"cpu":"1","memory":"2Gi"}});
        merge(
            &mut target,
            json!({"description":null,"grants":[2],"resources":{"cpu":"2"}}),
        );
        assert_eq!(
            target,
            json!({"grants":[2],"resources":{"cpu":"2","memory":"2Gi"}})
        );
    }

    #[test]
    fn full_crd_spec_rejects_unknown_nested_fields() {
        let crd = serde_json::to_value(Agent::crd()).unwrap();
        let schema = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"];
        assert!(
            reject_unknown(
                &json!({"project":"research","mystery":true}),
                schema,
                "spec"
            )
            .is_err()
        );
        assert!(
            reject_unknown(
                &json!({"project":"research","resources":{"mystery":true}}),
                schema,
                "spec"
            )
            .is_err()
        );
        assert!(reject_unknown(&json!({"project":"research","grants":[{"name":"model","model":{"models":["known"],"mystery":true}}]}), schema, "spec").is_err());
    }

    #[test]
    fn a_managed_agent_accepts_and_keeps_git_author() {
        let crd = serde_json::to_value(Agent::crd()).unwrap();
        let schema = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"];
        let spec = json!({
            "project": "research",
            "git": {"author": {"name": "Cicada", "email": "cicada@noreply.shdr.ch"}},
        });
        reject_unknown(&spec, schema, "spec").unwrap();
        let typed: AgentSpec = serde_json::from_value(spec.clone()).unwrap();
        let author = typed.git.unwrap().author.unwrap();
        assert_eq!(
            (author.name.as_str(), author.email.as_str()),
            ("Cicada", "cicada@noreply.shdr.ch")
        );
        assert!(
            reject_unknown(
                &json!({"project":"research","git":{"mystery":true}}),
                schema,
                "spec"
            )
            .is_err()
        );
        // A merge patch sets and clears the author like any other field.
        let mut merged = spec;
        merge(&mut merged, json!({"git": {"author": null}}));
        assert_eq!(merged["git"], json!({}));
    }
}

#[cfg(test)]
mod precondition_tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use parking_lot::Mutex;

    fn live(version: &str, migrating: bool) -> Value {
        json!({"apiVersion":"daimyo.shdr.ch/v1alpha1","kind":"Schedule",
            "metadata":{"name":"daily","namespace":"org-acme","uid":"original",
                "resourceVersion":version,"labels":{MANAGED:"api",INSTANCE:"test"},
                "managedFields":[{"manager":MANAGER,"operation":if migrating {"Update"} else {"Apply"},
                    "apiVersion":"daimyo.shdr.ch/v1alpha1","fieldsType":"FieldsV1","fieldsV1":{"f:spec":{}}}]},
            "spec":{}})
    }

    #[test]
    fn admission_ignores_controller_writes_but_rejects_spec_or_identity_changes() {
        let observed = live("1", false);
        let mut current = live("2", false);
        current["status"] = json!({"observedGeneration":1});
        current["metadata"]["finalizers"] = json!(["daimyo.shdr.ch/schedule"]);
        assert!(same_admitted_schedule(Some(&observed), Some(&current)));
        current["spec"]["paused"] = json!(true);
        assert!(!same_admitted_schedule(Some(&observed), Some(&current)));
        current["spec"] = observed["spec"].clone();
        current["metadata"]["uid"] = json!("replacement");
        assert!(!same_admitted_schedule(Some(&observed), Some(&current)));
        assert!(!same_admitted_schedule(Some(&observed), None));
        assert!(!same_admitted_schedule(None, Some(&current)));
        assert!(same_admitted_schedule(None, None));
    }

    fn stale_version() -> Value {
        json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409,
            "message":"Operation cannot be fulfilled on schedules.daimyo.shdr.ch daily: the object has been modified; please apply your changes to the latest version and try again"})
    }

    // Each scripted write checks both preconditions; unexpected retries fail immediately.
    async fn scripted_apply(
        create: bool,
        steps: Vec<(&'static str, Option<&'static str>, u16, Value)>,
    ) -> Result<Value, Problem> {
        let steps = Arc::new(Mutex::new(std::collections::VecDeque::from(steps)));
        let captured = steps.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let captured = captured.clone();
            async move {
                let (method, version, code, response) =
                    captured.lock().pop_front().expect("unexpected request");
                let actual_method = request.method().clone();
                if method == "MERGE" || method == "APPLY" {
                    assert_eq!(actual_method, http::Method::PATCH);
                    assert_eq!(
                        request.headers()[http::header::CONTENT_TYPE],
                        if method == "MERGE" {
                            "application/merge-patch+json"
                        } else {
                            "application/apply-patch+yaml"
                        }
                    );
                    assert!(!request.uri().to_string().contains("force=true"));
                } else {
                    assert_eq!(actual_method.as_str(), method);
                }
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                if let Some(version) = version {
                    let patch: Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(patch["metadata"]["resourceVersion"], version);
                    assert_eq!(patch["metadata"]["uid"], "original");
                }
                Ok::<_, std::io::Error>(
                    http::Response::builder()
                        .status(code)
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(response.to_string())))
                        .unwrap(),
                )
            }
        });
        let store = KubeManagedCrStore::new(kube::Client::new(service, "default"), "test");
        let previous = live("1", true);
        let doc = document(&store, "org-acme", "Schedule", "daily", json!({}));
        let result = store
            .apply(
                "org-acme",
                "Schedule",
                "daily",
                doc,
                (!create).then_some(&previous),
            )
            .await;
        assert!(steps.lock().is_empty(), "script was not completed");
        result
    }

    #[tokio::test]
    async fn create_and_update_retry_migration_and_ssa_with_fresh_preconditions() {
        for create in [true, false] {
            let mut steps = Vec::new();
            if create {
                steps.push(("POST", None, 201, live("1", true)));
            }
            steps.extend([
                ("MERGE", Some("1"), 409, stale_version()),
                ("GET", None, 200, live("2", true)),
                ("MERGE", Some("2"), 200, live("3", false)),
                ("APPLY", Some("3"), 409, stale_version()),
                ("GET", None, 200, live("4", false)),
                ("APPLY", Some("4"), 200, live("5", false)),
            ]);
            assert_eq!(
                scripted_apply(create, steps).await.unwrap()["metadata"]["resourceVersion"],
                "5"
            );
        }
    }

    #[tokio::test]
    async fn field_manager_conflict_surfaces_without_retry() {
        let error = json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409,
            "message":"Apply failed with 1 conflict: conflict with gitops: .spec.schedule",
            "details":{"causes":[{"reason":"FieldManagerConflict","field":".spec.schedule"}]}});
        let result = scripted_apply(
            false,
            vec![
                ("MERGE", Some("1"), 200, live("2", false)),
                ("APPLY", Some("2"), 409, error),
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(result.kind, ProblemKind::Conflict);
    }

    #[tokio::test]
    async fn retry_rejects_replacement_or_foreign_resource() {
        for replacement in [true, false] {
            let mut fresh = live("2", true);
            if replacement {
                fresh["metadata"]["uid"] = json!("replacement");
            } else {
                fresh["metadata"]["labels"][MANAGED] = json!("gitops");
            }
            let error = scripted_apply(
                false,
                vec![
                    ("MERGE", Some("1"), 409, stale_version()),
                    ("GET", None, 200, fresh),
                ],
            )
            .await
            .unwrap_err();
            assert_eq!(error.kind, ProblemKind::Conflict);
        }
    }

    #[tokio::test]
    async fn retry_returns_original_conflict_if_resource_disappears() {
        let missing = json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"});
        let error = scripted_apply(
            false,
            vec![
                ("MERGE", Some("1"), 409, stale_version()),
                ("GET", None, 404, missing),
            ],
        )
        .await
        .unwrap_err();
        assert_eq!(error.kind, ProblemKind::Conflict);
    }

    #[tokio::test]
    async fn resource_version_retries_are_bounded() {
        let mut steps = Vec::new();
        for attempt in 0..5 {
            steps.push(("MERGE", Some("1"), 409, stale_version()));
            if attempt < 4 {
                steps.push(("GET", None, 200, live("1", true)));
            }
        }
        assert_eq!(
            scripted_apply(false, steps).await.unwrap_err().kind,
            ProblemKind::Conflict
        );
    }

    #[tokio::test]
    async fn racing_create_conflicts_without_attempting_apply() {
        let methods = Arc::new(Mutex::new(Vec::new()));
        let captured = methods.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            captured.lock().push(request.method().clone());
            async move {
                let body = json!({"apiVersion":"v1","kind":"Status","status":"Failure","message":"already exists","reason":"AlreadyExists","code":409});
                Ok::<_, std::io::Error>(
                    http::Response::builder()
                        .status(409)
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(body.to_string())))
                        .unwrap(),
                )
            }
        });
        let store = KubeManagedCrStore::new(kube::Client::new(service, "default"), "test");
        let doc = document(&store, "org-acme", "Project", "research", json!({}));
        let error = store
            .apply("org-acme", "Project", "research", doc, None)
            .await
            .unwrap_err();
        assert_eq!(error.kind, ProblemKind::Conflict);
        assert_eq!(*methods.lock(), vec![http::Method::POST]);
    }

    async fn scripted_delete(
        steps: Vec<(&'static str, Option<&'static str>, u16, Value)>,
    ) -> Result<(), Problem> {
        let steps = Arc::new(Mutex::new(std::collections::VecDeque::from(steps)));
        let captured = steps.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let captured = captured.clone();
            async move {
                let (method, version, code, response) =
                    captured.lock().pop_front().expect("unexpected request");
                assert_eq!(request.method().as_str(), method);
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                if let Some(version) = version {
                    let params: Value = serde_json::from_slice(&bytes).unwrap();
                    assert_eq!(
                        params["preconditions"],
                        json!({"uid":"original","resourceVersion":version})
                    );
                }
                Ok::<_, std::io::Error>(
                    http::Response::builder()
                        .status(code)
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(response.to_string())))
                        .unwrap(),
                )
            }
        });
        let store = KubeManagedCrStore::new(kube::Client::new(service, "default"), "test");
        let result = store
            .delete("org-acme", "Schedule", "daily", &live("1", false))
            .await;
        assert!(steps.lock().is_empty(), "script was not completed");
        result
    }

    fn deleted() -> Value {
        json!({"apiVersion":"v1","kind":"Status","status":"Success"})
    }

    fn missing() -> Value {
        json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"})
    }

    fn stale_delete_version() -> Value {
        let mut error = stale_version();
        error["message"] = json!(
            "Operation cannot be fulfilled on Schedule.daimyo.shdr.ch daily: the ResourceVersion in the precondition (1) does not match the ResourceVersion in record (2). The object might have been modified"
        );
        error
    }

    #[tokio::test]
    async fn delete_retries_with_fresh_resource_version_and_same_uid() {
        let mut storage_conflict = stale_version();
        storage_conflict["message"] = json!(
            "Operation cannot be fulfilled on schedules.daimyo.shdr.ch daily: StorageError: invalid object, Code: 4, AdditionalErrorMsg: Precondition failed: ResourceVersion in precondition: 1, ResourceVersion in object meta: 2"
        );
        for error in [stale_delete_version(), storage_conflict, stale_version()] {
            scripted_delete(vec![
                ("DELETE", Some("1"), 409, error),
                ("GET", None, 200, live("2", false)),
                ("DELETE", Some("2"), 200, deleted()),
            ])
            .await
            .unwrap();
        }
    }

    #[tokio::test]
    async fn delete_retry_succeeds_if_resource_disappears() {
        scripted_delete(vec![
            ("DELETE", Some("1"), 409, stale_delete_version()),
            ("GET", None, 404, missing()),
        ])
        .await
        .unwrap();
        scripted_delete(vec![
            ("DELETE", Some("1"), 409, stale_delete_version()),
            ("GET", None, 200, live("2", false)),
            ("DELETE", Some("2"), 404, missing()),
        ])
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn delete_retry_rejects_changed_uid_or_ownership() {
        for changed in ["uid", "manager", "instance"] {
            let mut fresh = live("2", false);
            match changed {
                "uid" => fresh["metadata"]["uid"] = json!("replacement"),
                "manager" => fresh["metadata"]["labels"][MANAGED] = json!("gitops"),
                _ => fresh["metadata"]["labels"][INSTANCE] = json!("other-install"),
            }
            let error = scripted_delete(vec![
                ("DELETE", Some("1"), 409, stale_delete_version()),
                ("GET", None, 200, fresh),
            ])
            .await
            .unwrap_err();
            assert_eq!(error.kind, ProblemKind::Conflict);
        }
    }

    #[tokio::test]
    async fn delete_does_not_retry_unrelated_conflicts_or_initial_not_found() {
        let conflict = json!({"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Conflict","code":409,"message":"UID precondition failed"});
        assert_eq!(
            scripted_delete(vec![("DELETE", Some("1"), 409, conflict)])
                .await
                .unwrap_err()
                .kind,
            ProblemKind::Conflict
        );
        assert_eq!(
            scripted_delete(vec![("DELETE", Some("1"), 404, missing())])
                .await
                .unwrap_err()
                .kind,
            ProblemKind::NotFound
        );
    }

    #[tokio::test]
    async fn delete_resource_version_retries_are_bounded() {
        let mut steps = Vec::new();
        for attempt in 0..5 {
            steps.push(("DELETE", Some("1"), 409, stale_delete_version()));
            if attempt < 4 {
                steps.push(("GET", None, 200, live("1", false)));
            }
        }
        assert_eq!(
            scripted_delete(steps).await.unwrap_err().kind,
            ProblemKind::Conflict
        );
    }

    #[tokio::test]
    async fn delete_uses_both_uid_and_resource_version() {
        let captured = Arc::new(Mutex::new(None));
        let request_body = captured.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let request_body = request_body.clone();
            async move {
                assert_eq!(request.method(), http::Method::DELETE);
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                *request_body.lock() = Some(serde_json::from_slice::<Value>(&bytes).unwrap());
                let body = json!({"apiVersion":"v1","kind":"Status","status":"Success"});
                Ok::<_, std::io::Error>(
                    http::Response::builder()
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(body.to_string())))
                        .unwrap(),
                )
            }
        });
        let store = KubeManagedCrStore::new(kube::Client::new(service, "default"), "test");
        store
            .delete(
                "org-acme",
                "Agent",
                "writer",
                &json!({"metadata":{"uid":"original","resourceVersion":"42"}}),
            )
            .await
            .unwrap();
        let body = captured.lock();
        assert_eq!(
            body.as_ref().unwrap()["preconditions"],
            json!({"uid":"original","resourceVersion":"42"})
        );
    }
}

#[cfg(test)]
mod ownership_transfer_tests {
    use super::*;
    use http_body_util::{BodyExt, Full};
    use parking_lot::Mutex;

    #[tokio::test]
    async fn update_ownership_migrates_before_nonforcing_ssa_prunes_description() {
        let foreign = json!({"manager":"gitops","operation":"Apply","apiVersion":"daimyo.shdr.ch/v1alpha1","fieldsType":"FieldsV1","fieldsV1":{"f:metadata":{"f:annotations":{"f:foreign":{}}}}});
        let status = json!({"manager":MANAGER,"operation":"Update","subresource":"status","apiVersion":"daimyo.shdr.ch/v1alpha1","fieldsType":"FieldsV1","fieldsV1":{"f:status":{}}});
        let own_update = json!({"manager":MANAGER,"operation":"Update","apiVersion":"daimyo.shdr.ch/v1alpha1","fieldsType":"FieldsV1","fieldsV1":{"f:spec":{"f:description":{}}}});
        let own_apply = json!({"manager":MANAGER,"operation":"Apply","apiVersion":"daimyo.shdr.ch/v1alpha1","fieldsType":"FieldsV1","fieldsV1":{"f:spec":{"f:project":{}}}});
        let requests = Arc::new(Mutex::new(Vec::new()));
        let captured = requests.clone();
        let live = Arc::new(Mutex::new(
            json!({"apiVersion":"daimyo.shdr.ch/v1alpha1","kind":"Project","metadata":{"name":"research","namespace":"org-acme","uid":"original","resourceVersion":"42","labels":{MANAGED:"api",INSTANCE:"test"},"managedFields":[own_update,foreign.clone(),status.clone(),own_apply]},"spec":{"description":"remove me"}}),
        ));
        let response_live = live.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let captured = captured.clone();
            let response_live = response_live.clone();
            async move {
                let content_type = request.headers()[http::header::CONTENT_TYPE]
                    .to_str()
                    .unwrap()
                    .to_owned();
                let uri = request.uri().to_string();
                let bytes = request.into_body().collect().await.unwrap().to_bytes();
                let patch: Value = serde_json::from_slice(&bytes).unwrap();
                captured
                    .lock()
                    .push((content_type.clone(), uri, patch.clone()));
                let mut live = response_live.lock();
                if content_type == "application/merge-patch+json" {
                    merge(&mut live, patch);
                    live["metadata"]["resourceVersion"] = json!("43");
                }
                Ok::<_, std::io::Error>(
                    http::Response::builder()
                        .header("content-type", "application/json")
                        .body(Full::new(bytes::Bytes::from(live.to_string())))
                        .unwrap(),
                )
            }
        });
        let store = KubeManagedCrStore::new(kube::Client::new(service, "default"), "test");
        let previous = live.lock().clone();
        let replacement = document(&store, "org-acme", "Project", "research", json!({}));
        store
            .apply(
                "org-acme",
                "Project",
                "research",
                replacement,
                Some(&previous),
            )
            .await
            .unwrap();
        let requests = requests.lock();
        assert_eq!(requests.len(), 2);
        assert_eq!(requests[0].0, "application/merge-patch+json");
        assert_eq!(requests[0].2["metadata"]["uid"], "original");
        assert_eq!(requests[0].2["metadata"]["resourceVersion"], "42");
        let fields = requests[0].2["metadata"]["managedFields"]
            .as_array()
            .unwrap();
        assert!(fields.contains(&foreign));
        assert!(fields.contains(&status));
        let ours: Vec<_> = fields
            .iter()
            .filter(|entry| entry["manager"] == MANAGER && entry["subresource"].is_null())
            .collect();
        assert_eq!(ours.len(), 1);
        assert_eq!(ours[0]["operation"], "Apply");
        assert_eq!(
            ours[0]["fieldsV1"],
            json!({"f:spec":{"f:description":{},"f:project":{}}})
        );
        assert_eq!(requests[1].0, "application/apply-patch+yaml");
        assert!(requests[1].1.contains("fieldManager=daimyo-api"));
        assert!(!requests[1].1.contains("force=true"));
        assert_eq!(requests[1].2["metadata"]["resourceVersion"], "43");
        assert!(requests[1].2["spec"].get("description").is_none());
    }

    #[test]
    fn namespace_guard_matches_controller_mapping() {
        let org = OrgName::new("acme").unwrap();
        assert!(validate_namespace("org-acme", &org).is_ok());
        assert!(validate_namespace("org-other", &org).is_err());
    }

    #[test]
    fn already_applied_fields_need_no_transfer() {
        assert!(
            apply_owned_fields(
                &json!([{"manager":MANAGER,"operation":"Apply","fieldsV1":{"f:spec":{}}}])
            )
            .is_none()
        );
    }
}

#[cfg(test)]
mod bundle_validation_tests {
    use super::*;
    use daimyo_types::crd::BundleStorageRef;

    fn spec(entries: &[(u32, Value)]) -> ConfigBundleSpec {
        ConfigBundleSpec {
            versions: entries
                .iter()
                .map(|(version, contents)| {
                    BundleVersion::inline(*version, FreeformJson(contents.clone()))
                })
                .collect(),
        }
    }

    #[test]
    fn accepts_strictly_increasing_versions_and_canonical_key_reordering() {
        let v1 = spec(&[(1, json!({"files": {"b": "2", "a": "1"}}))]);
        assert_eq!(validate_bundle_spec("demo", &v1, None).unwrap(), 1);

        let appended = spec(&[
            (1, json!({"files": {"a": "1", "b": "2"}})),
            (2, json!({"files": {"a": "1", "c": "3"}})),
        ]);
        assert_eq!(
            validate_bundle_spec("demo", &appended, Some(&v1)).unwrap(),
            2
        );
    }

    #[test]
    fn rejects_empty_zero_non_increasing_and_non_object_versions() {
        assert_eq!(
            validate_bundle_spec("demo", &spec(&[]), None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            validate_bundle_spec("demo", &spec(&[(0, json!({}))]), None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            validate_bundle_spec("demo", &spec(&[(2, json!({})), (2, json!({}))]), None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            validate_bundle_spec("demo", &spec(&[(2, json!({})), (1, json!({}))]), None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
        assert_eq!(
            validate_bundle_spec("demo", &spec(&[(1, json!(["not-an-object"]))]), None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
    }

    #[test]
    fn enforces_append_only_against_existing_versions() {
        let existing = spec(&[
            (1, json!({"files": {"skills/a/SKILL.md": "v1"}})),
            (2, json!({"files": {"skills/a/SKILL.md": "v2"}})),
        ]);
        let dropped = spec(&[(2, json!({"files": {"skills/a/SKILL.md": "v2"}}))]);
        assert_eq!(
            validate_bundle_spec("demo", &dropped, Some(&existing))
                .unwrap_err()
                .kind,
            ProblemKind::Conflict
        );
        let mutated = spec(&[
            (1, json!({"files": {"skills/a/SKILL.md": "tampered"}})),
            (2, json!({"files": {"skills/a/SKILL.md": "v2"}})),
        ]);
        assert_eq!(
            validate_bundle_spec("demo", &mutated, Some(&existing))
                .unwrap_err()
                .kind,
            ProblemKind::Conflict
        );
    }

    #[test]
    fn validates_storage_refs_and_allows_hash_preserving_inline_to_storage_migration() {
        let v1_body = json!({"files": {"skills/a/SKILL.md": "v1"}});
        let v2_body = json!({"files": {"skills/b/SKILL.md": "v2"}});
        let h1 = daimyo_config::content_hash(&v1_body);
        let h2 = daimyo_config::content_hash(&v2_body);
        let existing_inline = spec(&[(1, v1_body.clone())]);

        let migrated = ConfigBundleSpec {
            versions: vec![
                BundleVersion::stored(
                    1,
                    BundleStorageRef {
                        key: daimyo_config::bundle_storage_key("demo", &h1),
                        sha256: h1.clone(),
                        skills: vec!["a".to_owned()],
                    },
                ),
                BundleVersion::stored(
                    2,
                    BundleStorageRef {
                        key: daimyo_config::bundle_storage_key("demo", &h2),
                        sha256: h2.clone(),
                        skills: vec!["b".to_owned()],
                    },
                ),
            ],
        };
        assert_eq!(
            validate_bundle_spec("demo", &migrated, Some(&existing_inline)).unwrap(),
            2
        );
        assert!(migrates_inline_to_storage(&existing_inline, &migrated));

        // Wrong sha256 on v1 fails append-only immutability with Conflict.
        let tampered_storage = ConfigBundleSpec {
            versions: vec![BundleVersion::stored(
                1,
                BundleStorageRef {
                    key: daimyo_config::bundle_storage_key("demo", &h2),
                    sha256: h2.clone(),
                    skills: vec!["b".to_owned()],
                },
            )],
        };
        assert_eq!(
            validate_bundle_spec("demo", &tampered_storage, Some(&existing_inline))
                .unwrap_err()
                .kind,
            ProblemKind::Conflict
        );

        // Setting both contents and storage, or neither, is InvalidInput.
        let both = ConfigBundleSpec {
            versions: vec![BundleVersion {
                version: 1,
                contents: Some(FreeformJson(v1_body)),
                storage: Some(BundleStorageRef {
                    key: daimyo_config::bundle_storage_key("demo", &h1),
                    sha256: h1.clone(),
                    skills: Vec::new(),
                }),
            }],
        };
        assert_eq!(
            validate_bundle_spec("demo", &both, None).unwrap_err().kind,
            ProblemKind::InvalidInput
        );
        let neither = ConfigBundleSpec {
            versions: vec![BundleVersion {
                version: 1,
                contents: None,
                storage: None,
            }],
        };
        assert_eq!(
            validate_bundle_spec("demo", &neither, None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );

        // Cross-bundle storage key is refused with InvalidInput.
        let cross_bundle = ConfigBundleSpec {
            versions: vec![BundleVersion::stored(
                1,
                BundleStorageRef {
                    key: daimyo_config::bundle_storage_key("other", &h1),
                    sha256: h1,
                    skills: Vec::new(),
                },
            )],
        };
        assert_eq!(
            validate_bundle_spec("demo", &cross_bundle, None)
                .unwrap_err()
                .kind,
            ProblemKind::InvalidInput
        );
    }

    #[test]
    fn bundle_view_extracts_sorted_skills_from_latest_version_nested_flat_and_storage() {
        let bundle = spec(&[
            (1, json!({"files": {"skills/old-only/SKILL.md": "# Old"}})),
            (
                3,
                json!({
                    "files": {
                        "skills/zeta/SKILL.md": "# Zeta",
                        "skills/alpha/SKILL.md": "# Alpha",
                        "skills/alpha/refs/guide.md": "# Ref",
                        "skills/incomplete/README.md": "no skill md",
                        "skills/nested/sub/SKILL.md": "nested dir ignored",
                        "skills/non-string/SKILL.md": 42,
                        "agents/worker.md": "# Worker",
                    }
                }),
            ),
            (2, json!({"files": {"skills/mid/SKILL.md": "# Mid"}})),
        ]);
        let view = BundleView::from_versions("foundry-skills".to_owned(), &bundle.versions);
        assert_eq!(
            serde_json::to_value(&view).unwrap(),
            json!({
                "name": "foundry-skills",
                "latestVersion": 3,
                "versions": [1, 2, 3],
                "skills": ["alpha", "zeta"],
            })
        );

        // Flat contents (without nested `files` object) are also supported gracefully.
        let flat = spec(&[(
            1,
            json!({
                "skills/skill-b/SKILL.md": "# B",
                "skills/skill-a/SKILL.md": "# A",
                "skills/no-md/notes.md": "skip",
            }),
        )]);
        let flat_view = BundleView::from_versions("flat-skills".to_owned(), &flat.versions);
        assert_eq!(
            serde_json::to_value(&flat_view).unwrap(),
            json!({
                "name": "flat-skills",
                "latestVersion": 1,
                "versions": [1],
                "skills": ["skill-a", "skill-b"],
            })
        );

        // Storage-backed versions report their cached sorted skill names without S3 reads.
        let sha = "a".repeat(64);
        let stored_versions = vec![BundleVersion::stored(
            4,
            BundleStorageRef {
                key: daimyo_config::bundle_storage_key("s3-skills", &sha),
                sha256: sha,
                skills: vec!["zeta".to_owned(), "alpha".to_owned()],
            },
        )];
        let stored_view = BundleView::from_versions("s3-skills".to_owned(), &stored_versions);
        assert_eq!(
            serde_json::to_value(&stored_view).unwrap(),
            json!({
                "name": "s3-skills",
                "latestVersion": 4,
                "versions": [4],
                "skills": ["alpha", "zeta"],
            })
        );
    }
}
