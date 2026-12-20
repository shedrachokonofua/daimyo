//! Data stores (roadmap P1b): first-class StateStore records (#22) and
//! DocStore documents (#23), scoped `org | project | swarm | session`, with
//! one attachment contract (#24), reactive machine subscriptions (#25) and
//! transactional machine writes (#26).
//!
//! Core reads and writes run on ordinary PostgreSQL: Cedar decides every
//! call here (the `DataStore` resource, `state::*` / `doc::*` actions), and a
//! task reaches only what is attached to it. Disclosure is cell-level: an
//! attachment may name the top-level fields it discloses, and projections
//! expose only declared aliases — there is no raw-JSONB query path. When the
//! `pg_cedar` extension is present the database enforces the same decisions
//! again (see [`crate::stores::cedar`]).

#![allow(clippy::result_large_err)]

pub mod cedar;
pub mod doc;
mod restoration;

use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{TimeDelta, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::data_stores::{self as rows, Committed, Filter, Op, StoreRow, WriteError};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

use crate::EngineDeps;

fn unavailable(err: impl std::fmt::Display) -> Problem {
    tracing::warn!(error = %err, "data store unavailable");
    Problem::new(ProblemKind::Unavailable).with_detail("the data store is unavailable")
}

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail.into())
}

fn not_found(what: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("{what} is unavailable"))
}

/// A declared projection: a collection's fields under aliases (#22).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Projection {
    /// The collection projected.
    pub collection: String,
    /// Alias → dotted path in the record.
    pub fields: BTreeMap<String, String>,
    /// Aliases callers may filter on; every alias when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub filter: Vec<String>,
    /// Aliases callers may sort on; every alias when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sort: Vec<String>,
}

/// Limits under the contract defaults (never above them).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Limits {
    /// Live records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub records: Option<i64>,
    /// Live JSON bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<i64>,
    /// Collections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collections: Option<i64>,
}

/// A store's spec.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StoreSpec {
    /// Limits.
    #[serde(default)]
    pub limits: Limits,
    /// Typed projections by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub projections: BTreeMap<String, Projection>,
    /// A DocStore's backend, fixed at creation: `loro` (pg_loro CRDT
    /// documents) when the extension is installed, else `keys` (per-key
    /// versions on plain PostgreSQL). Set by the engine, never the caller.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backend: Option<String>,
}

impl StoreSpec {
    fn validate(&self) -> Result<(), Problem> {
        for (name, p) in &self.projections {
            if !rows::valid_name(name) || !rows::valid_name(&p.collection) {
                return Err(invalid(format!("projection {name}: invalid name")));
            }
            if p.fields.is_empty() {
                return Err(invalid(format!("projection {name} declares no fields")));
            }
            for (alias, path) in &p.fields {
                let ok = rows::valid_name(alias)
                    && !path.is_empty()
                    && path.split('.').all(|seg| {
                        !seg.is_empty()
                            && seg
                                .bytes()
                                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
                    });
                if !ok {
                    return Err(invalid(format!("projection {name}.{alias}: invalid path")));
                }
            }
            for alias in p.filter.iter().chain(&p.sort) {
                if !p.fields.contains_key(alias) {
                    return Err(invalid(format!("projection {name}: unknown alias {alias}")));
                }
            }
        }
        Ok(())
    }
}

/// `POST /v1/data-stores`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateDataStore {
    /// Org.
    pub org: OrgName,
    /// Project.
    pub project: ProjectName,
    /// Name, unique in the org.
    pub name: String,
    /// `state` or `doc`.
    pub kind: String,
    /// `org`, `project` (default), `swarm` or `session`.
    #[serde(default)]
    pub scope: Option<String>,
    /// The swarm or session id for those scopes.
    #[serde(default)]
    pub scope_id: Option<String>,
    /// Spec.
    #[serde(default)]
    pub spec: StoreSpec,
}

/// An attachment request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AttachDataStore {
    /// `task` or `session`.
    pub workload_kind: String,
    /// Its id.
    pub workload_id: String,
    /// `read` (default) or `write`.
    #[serde(default)]
    pub access: Option<String>,
    /// Top-level fields disclosed; all when absent.
    #[serde(default)]
    pub fields: Option<Vec<String>>,
    /// Opt into upkeep (#24).
    #[serde(default)]
    pub upkeep: bool,
}

/// A record write.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StateWrite {
    /// `put` (default), `patch`, `delete` or `restore`.
    #[serde(default)]
    pub op: Option<String>,
    /// The document (put) or merge patch (patch).
    #[serde(default)]
    pub data: Value,
    /// Required version; `0` creates.
    #[serde(default)]
    pub expected_version: Option<i64>,
    /// The version to restore.
    #[serde(default)]
    pub restore_version: Option<i64>,
    /// `inc` / `dec`: the dotted counter field.
    #[serde(default)]
    pub field: Option<String>,
    /// `inc` / `dec`: the amount (default 1).
    #[serde(default)]
    pub by: Option<i64>,
    /// `inc` / `dec`: the floor.
    #[serde(default)]
    pub min: Option<i64>,
    /// `inc` / `dec`: the ceiling.
    #[serde(default)]
    pub max: Option<i64>,
    /// Retry identity.
    #[serde(default)]
    pub request_id: Option<String>,
    /// Expiry of a put, in seconds.
    #[serde(default)]
    pub ttl_secs: Option<u64>,
    /// Why.
    #[serde(default)]
    pub reason: Option<String>,
    /// A fencing token (D7): the write commits only while the lease that
    /// issued it is still held, so a holder whose lease lapsed cannot write.
    #[serde(default)]
    pub fence: Option<Fence>,
}

/// A lease's fencing token, as a writer presents it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Fence {
    /// The leased resource key.
    pub resource: String,
    /// The token the grant carried.
    pub fencing_token: i64,
}

/// Refuses a write whose fence names a lease that is no longer held. The
/// lease row is share-locked, so a release or expiry waits for this write's
/// transaction and the check holds until commit.
pub(crate) async fn check_fence(
    conn: &mut PgConnection,
    org: &str,
    fence: &Fence,
) -> Result<(), Problem> {
    let held = daimyo_store::leases::lock_fence(conn, org, &fence.resource, fence.fencing_token)
        .await
        .map_err(unavailable)?;
    if !held {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!(
                "the lease on {} with fencing token {} is no longer held",
                fence.resource, fence.fencing_token
            ))
            .with_extra("code", json!("fenced")));
    }
    Ok(())
}

/// One filter in a projection query.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct QueryFilter {
    /// Alias.
    pub field: String,
    /// `eq` (default), `ne`, `gt`, `gte`, `lt`, `lte`, `exists`.
    #[serde(default)]
    pub op: Option<String>,
    /// Comparand.
    #[serde(default)]
    pub value: Value,
}

/// A projection query.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StateQuery {
    /// Filters (ANDed).
    #[serde(default)]
    pub filter: Vec<QueryFilter>,
    /// Sort alias.
    #[serde(default)]
    pub sort: Option<String>,
    /// Descending.
    #[serde(default)]
    pub desc: bool,
    /// At most 100.
    #[serde(default)]
    pub limit: Option<i64>,
    /// The previous page's cursor.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// The authority a call runs with.
struct Authority {
    context: AuthzContext,
    fields: Option<Vec<String>>,
}

/// The data store service.
#[derive(Clone)]
pub struct DataStores {
    deps: Arc<EngineDeps>,
}

impl DataStores {
    /// A service over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    async fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
        context: &AuthzContext,
    ) -> Result<(), Problem> {
        authorize(&self.deps, principal, action, resource, context).await
    }

    /// Resolves the caller's authority over `store` and authorizes `action`,
    /// in the engine and then in the database ([`db_gate`]). An invisible
    /// store answers like a missing one.
    async fn authorized(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        store: &str,
        action: Action,
    ) -> Result<(StoreRow, Authority), Problem> {
        let (row, authority) = self
            .authorized_in_engine(conn, principal, store, action)
            .await?;
        db_gate(conn, principal, &row, &authority.context, action).await?;
        Ok((row, authority))
    }

    /// [`Self::authorized`] without the database's decision, for a call
    /// that gates several stores at once ([`db_gate_all`]).
    async fn authorized_in_engine(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        store: &str,
        action: Action,
    ) -> Result<(StoreRow, Authority), Problem> {
        // Hold the store's authority until this call commits (INV-AUTH-5).
        rows::lock_authority(conn, principal.org().as_str(), store, false)
            .await
            .map_err(unavailable)?;
        let row = rows::get(conn, principal.org().as_str(), store)
            .await
            .map_err(unavailable)?
            .filter(|s| s.state == "active")
            .ok_or_else(|| not_found(&format!("data store {store}")))?;
        let context = crate::admission::caller_context(conn, principal).await;
        let fields = match principal.workload() {
            Some(workload) => {
                let (kind, id) = crate::memory::workload_key(workload);
                rows::grants(conn, &row.org_id, kind, id)
                    .await
                    .map_err(unavailable)?
                    .into_iter()
                    .find(|a| a.store == store)
                    .and_then(|a| a.fields)
            }
            None => None,
        };
        // A workload reaches only its own project's stores.
        if let Principal::Workload { project, .. } = principal
            && project.as_str() != row.project
        {
            return Err(not_found(&format!("data store {store}")));
        }
        self.authorize(principal, action, resource_of(&row)?, &context)
            .await
            .map_err(|p| {
                if matches!(
                    action,
                    Action::StateRead | Action::DocRead | Action::StateList
                ) {
                    not_found(&format!("data store {store}"))
                } else {
                    p
                }
            })?;
        Ok((row, Authority { context, fields }))
    }

    /// `POST /v1/data-stores`.
    pub async fn create(
        &self,
        principal: &Principal,
        req: &CreateDataStore,
    ) -> Result<StoreRow, Problem> {
        if !rows::valid_name(&req.name) {
            return Err(invalid("a store name is [A-Za-z0-9_.:-]{1,128}"));
        }
        if !matches!(req.kind.as_str(), "state" | "doc") {
            return Err(invalid("kind is state or doc"));
        }
        if principal.org() != &req.org {
            return Err(not_found("the project"));
        }
        req.spec.validate()?;
        let mut spec = req.spec.clone();
        spec.backend = None;
        let scope = req.scope.as_deref().unwrap_or("project");
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let scope_id = match scope {
            "org" => req.org.to_string(),
            "project" => req.project.to_string(),
            "swarm" => {
                let id = req
                    .scope_id
                    .clone()
                    .ok_or_else(|| invalid("a swarm scope needs scopeId"))?;
                let ok: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT FROM swarms WHERE id = $1 AND org_id = $2 AND project = $3 \
                     AND state = 'open')",
                )
                .bind(&id)
                .bind(req.org.as_str())
                .bind(req.project.as_str())
                .fetch_one(&mut *tx)
                .await
                .map_err(unavailable)?;
                if !ok {
                    return Err(not_found(&format!("swarm {id}")));
                }
                id
            }
            "session" => {
                let id = req
                    .scope_id
                    .clone()
                    .ok_or_else(|| invalid("a session scope needs scopeId"))?;
                let ok: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT FROM sessions WHERE id = $1 AND org_id = $2 AND project = $3 \
                     AND state <> 'closed')",
                )
                .bind(&id)
                .bind(req.org.as_str())
                .bind(req.project.as_str())
                .fetch_one(&mut *tx)
                .await
                .map_err(unavailable)?;
                if !ok {
                    return Err(not_found(&format!("session {id}")));
                }
                id
            }
            other => return Err(invalid(format!("unknown scope {other}"))),
        };
        let context = crate::admission::caller_context(&mut tx, principal).await;
        self.authorize(
            principal,
            Action::StoreCreate,
            Resource::Project {
                org: req.org.clone(),
                project: req.project.clone(),
            },
            &context,
        )
        .await?;
        if req.kind == "doc" {
            spec.backend = Some(doc::backend_for_new(&mut tx).await?.to_owned());
        }
        let spec = serde_json::to_value(&spec).map_err(unavailable)?;
        let owner = principal.sub();
        let inserted = rows::insert(
            &mut tx,
            &rows::NewStore {
                org_id: req.org.as_str(),
                name: &req.name,
                kind: &req.kind,
                project: req.project.as_str(),
                scope_kind: scope,
                scope_id: &scope_id,
                owner: &owner,
                spec: &spec,
            },
        )
        .await
        .map_err(unavailable)?;
        if !inserted {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("data store {} exists", req.name)));
        }
        attach_projections(&mut tx, req.org.as_str(), &req.name, &req.spec).await?;
        // A workload that creates a store holds it (it is its owner).
        if let Some(workload) = principal.workload() {
            let (kind, id) = crate::memory::workload_key(workload);
            rows::attach(
                &mut tx,
                req.org.as_str(),
                kind,
                id,
                &req.name,
                "write",
                None,
                false,
                &owner,
            )
            .await
            .map_err(unavailable)?;
        }
        let row = rows::get(&mut tx, req.org.as_str(), &req.name)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| unavailable("store vanished"))?;
        tx.commit().await.map_err(unavailable)?;
        Ok(row)
    }

    /// `GET /v1/data-stores?org=&project=`: the stores the caller can read.
    pub async fn list(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
    ) -> Result<Vec<StoreRow>, Problem> {
        if principal.org() != org {
            return Ok(Vec::new());
        }
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let all = rows::list(&mut conn, org.as_str(), project.as_str())
            .await
            .map_err(unavailable)?;
        let context = crate::admission::caller_context(&mut conn, principal).await;
        if let Principal::Workload { project: own, .. } = principal
            && own != project
        {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for row in all.into_iter().filter(|r| r.state == "active") {
            let action = if row.kind == "doc" {
                Action::DocRead
            } else {
                Action::StateList
            };
            if self
                .authorize(principal, action, resource_of(&row)?, &context)
                .await
                .is_ok()
            {
                out.push(row);
            }
        }
        Ok(out)
    }

    /// `PUT /v1/swarms/{id}/memory-upkeep/{store}`: opts the swarm's member
    /// turns into a memory store's dreaming, over verified outcomes only
    /// (#24). The caller must see the swarm and write the memory store.
    pub async fn set_swarm_memory_upkeep(
        &self,
        principal: &Principal,
        swarm: &daimyo_types::ids::SwarmId,
        store: &str,
        on: bool,
    ) -> Result<Value, Problem> {
        let view = crate::swarm::Swarms::new(self.deps.clone())
            .get(principal, swarm)
            .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let memory = daimyo_store::memory::get_store(&mut tx, principal.org().as_str(), store)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(&format!("memory store {store}")))?;
        if memory.project != view.project.as_str() {
            return Err(not_found(&format!("memory store {store}")));
        }
        let context = crate::admission::caller_context(&mut tx, principal).await;
        self.authorize(
            principal,
            Action::MemoryWrite,
            Resource::MemoryStore {
                org: principal.org().clone(),
                project: view.project.clone(),
                name: store.to_owned(),
                owner: memory.owner.clone(),
            },
            &context,
        )
        .await?;
        daimyo_store::memory::set_swarm_upkeep(
            &mut tx,
            principal.org().as_str(),
            swarm.as_ref(),
            store,
            on,
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(json!({"swarm": swarm.to_string(), "store": store, "upkeep": on}))
    }

    /// `GET /v1/data-stores/{name}`.
    pub async fn get(&self, principal: &Principal, store: &str) -> Result<StoreRow, Problem> {
        let mut conn = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let kind_read = self.kind_read(&mut conn, principal, store).await?;
        let (row, _) = self
            .authorized(&mut conn, principal, store, kind_read)
            .await?;
        conn.commit().await.map_err(unavailable)?;
        Ok(row)
    }

    async fn kind_read(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        store: &str,
    ) -> Result<Action, Problem> {
        Ok(
            match rows::get(conn, principal.org().as_str(), store)
                .await
                .map_err(unavailable)?
                .map(|r| r.kind)
                .as_deref()
            {
                Some("doc") => Action::DocRead,
                _ => Action::StateRead,
            },
        )
    }

    /// `DELETE /v1/data-stores/{name}`: closes it and revokes every grant.
    pub async fn close(&self, principal: &Principal, store: &str) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        // Exclusive before the shared one `authorized` takes: a revocation
        // waits for the calls in flight and is never one of two upgrades.
        rows::lock_authority(&mut tx, principal.org().as_str(), store, true)
            .await
            .map_err(unavailable)?;
        let (row, _) = self
            .authorized(&mut tx, principal, store, Action::StoreDelete)
            .await?;
        rows::close(&mut tx, &row.org_id, store)
            .await
            .map_err(unavailable)?;
        if cedar::detect(&mut tx).await.cedar {
            cedar::revoke_store(&mut tx, &row.org_id, store, None).await?;
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    /// `PUT /v1/data-stores/{name}/attachments`: grants a store to one task
    /// or session (#24). A delegating task can only narrow what it holds:
    /// write only when it writes, and only fields it sees.
    pub async fn attach(
        &self,
        principal: &Principal,
        store: &str,
        req: &AttachDataStore,
    ) -> Result<rows::Attachment, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let attached = self.attach_in(&mut tx, principal, store, req).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(attached)
    }

    /// [`DataStores::attach`] inside the caller's transaction (a swarm's
    /// bootstrap attaches its stores in the swarm's own create).
    pub(crate) async fn attach_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        store: &str,
        req: &AttachDataStore,
    ) -> Result<rows::Attachment, Problem> {
        let access = req.access.as_deref().unwrap_or("read");
        if !matches!(access, "read" | "write") {
            return Err(invalid("access is read or write"));
        }
        if !matches!(
            req.workload_kind.as_str(),
            "task" | "session" | "swarm" | "workflow"
        ) {
            return Err(invalid("workloadKind is task, session, swarm or workflow"));
        }
        let (row, authority) = self
            .authorized(&mut *tx, principal, store, Action::StoreAttach)
            .await?;
        if principal.workload().is_some() {
            if access == "write" && !authority.context.stores_write.iter().any(|s| s == store) {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail("a task passes on only the access it holds"));
            }
            if let Some(own) = &authority.fields {
                let narrower = req
                    .fields
                    .as_ref()
                    .is_some_and(|f| f.iter().all(|x| own.contains(x)));
                if !narrower {
                    return Err(Problem::new(ProblemKind::PolicyDenied)
                        .with_detail("a task passes on only the fields it sees"));
                }
            }
        }
        let exists: bool = match req.workload_kind.as_str() {
            "task" => sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM tasks WHERE id = $1 AND org_id = $2 AND project = $3)",
            ),
            "swarm" => sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM swarms WHERE id = $1 AND org_id = $2 AND project = $3 \
                 AND state = 'open')",
            ),
            "workflow" => sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM workflows WHERE name = $1 AND org_id = $2 AND project = $3)",
            ),
            _ => sqlx::query_scalar(
                "SELECT EXISTS (SELECT FROM sessions WHERE id = $1 AND org_id = $2 AND project = $3 \
                 AND state <> 'closed')",
            ),
        }
        .bind(&req.workload_id)
        .bind(&row.org_id)
        .bind(&row.project)
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        if !exists {
            return Err(not_found(&format!(
                "{} {}",
                req.workload_kind, req.workload_id
            )));
        }
        rows::attach(
            &mut *tx,
            &row.org_id,
            &req.workload_kind,
            &req.workload_id,
            store,
            access,
            req.fields.as_deref(),
            req.upkeep,
            &principal.sub(),
        )
        .await
        .map_err(unavailable)?;
        Ok(rows::Attachment {
            workload_kind: req.workload_kind.clone(),
            workload_id: req.workload_id.clone(),
            store: store.to_owned(),
            access: access.to_owned(),
            fields: req.fields.clone(),
            upkeep: req.upkeep,
        })
    }

    /// `DELETE /v1/data-stores/{name}/attachments/{kind}/{id}`: revokes.
    pub async fn detach(
        &self,
        principal: &Principal,
        store: &str,
        workload_kind: &str,
        workload_id: &str,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        rows::lock_authority(&mut tx, principal.org().as_str(), store, true)
            .await
            .map_err(unavailable)?;
        let (row, _) = self
            .authorized(&mut tx, principal, store, Action::StoreAttach)
            .await?;
        if !rows::detach(&mut tx, &row.org_id, workload_kind, workload_id, store)
            .await
            .map_err(unavailable)?
        {
            return Err(not_found("the attachment"));
        }
        // Grants reissue on next use against the remaining attachments.
        if cedar::detect(&mut tx).await.cedar {
            cedar::revoke_store(&mut tx, &row.org_id, store, None).await?;
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    /// `GET /v1/data-stores/{name}/records/{collection}/{id}`. An invisible,
    /// deleted, expired or missing record answers the same way.
    pub async fn read(
        &self,
        principal: &Principal,
        store: &str,
        collection: &str,
        id: &str,
    ) -> Result<Value, Problem> {
        let mut conn = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (row, authority) = self
            .authorized(&mut conn, principal, store, Action::StateRead)
            .await?;
        let record = rows::record(&mut conn, &row.org_id, store, collection, id)
            .await
            .map_err(unavailable)?
            .filter(|r| r.is_live(Utc::now()))
            .ok_or_else(|| not_found("the record"))?;
        conn.commit().await.map_err(unavailable)?;
        Ok(json!({
            "collection": record.collection,
            "id": record.id,
            "version": record.version,
            "data": rows::disclose(record.data.as_ref().unwrap_or(&Value::Null), authority.fields.as_deref()),
            "updatedAt": record.updated_at,
            "expiresAt": record.expires_at,
        }))
    }

    /// `PUT /v1/data-stores/{name}/records/{collection}/{id}`.
    pub async fn write(
        &self,
        principal: &Principal,
        store: &str,
        collection: &str,
        id: &str,
        req: &StateWrite,
    ) -> Result<Committed, Problem> {
        let op = op_of(req)?;
        let action = match (&op, req.expected_version) {
            (Op::Put(_), Some(0)) => Action::StateCreate,
            (Op::Put(_) | Op::Patch(_) | Op::Inc { .. }, _) => Action::StateUpdate,
            (Op::Delete, _) => Action::StateDelete,
            (Op::Restore(_), _) => Action::StateRestore,
        };
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (row, authority) = self.authorized(&mut tx, principal, store, action).await?;
        if matches!(op, Op::Restore(_)) {
            // Restore needs history access as well as restore authority.
            self.authorize(
                principal,
                Action::StateHistory,
                resource_of(&row)?,
                &authority.context,
            )
            .await?;
        }
        if let Some(fence) = &req.fence {
            check_fence(&mut tx, &row.org_id, fence).await?;
        }
        let digest = digest(collection, id, req);
        let actor = principal.sub();
        let expires_at = req
            .ttl_secs
            .map(|s| Utc::now() + TimeDelta::seconds(i64::try_from(s).unwrap_or(i64::MAX / 2)));
        let committed = rows::write(
            &mut tx,
            &rows::Write {
                org: &row.org_id,
                store,
                collection,
                id,
                op,
                expected_version: req.expected_version,
                request_id: req.request_id.as_deref(),
                digest: &digest,
                actor: &actor,
                task: principal.task_id().map(|t| t.as_str()),
                reason: req.reason.as_deref(),
                expires_at,
                fields: authority.fields.as_deref(),
                hop: 0,
            },
        )
        .await
        .map_err(write_problem)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(committed)
    }

    /// `GET /v1/data-stores/{name}/records/{collection}/{id}/history`.
    pub async fn history(
        &self,
        principal: &Principal,
        store: &str,
        collection: &str,
        id: &str,
    ) -> Result<Vec<Value>, Problem> {
        let mut conn = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (row, authority) = self
            .authorized(&mut conn, principal, store, Action::StateHistory)
            .await?;
        let versions = rows::history(&mut conn, &row.org_id, store, collection, id, 100)
            .await
            .map_err(unavailable)?;
        conn.commit().await.map_err(unavailable)?;
        Ok(versions
            .into_iter()
            .map(|mut v| {
                if let Some(data) = v.get("data").cloned() {
                    v["data"] = rows::disclose(&data, authority.fields.as_deref());
                }
                v
            })
            .collect())
    }

    /// `POST /v1/data-stores/{name}/projections/{projection}/query`: one
    /// approved projection, approved filter and sort aliases only, at most
    /// 100 rows a page, re-authorized every page.
    pub async fn query(
        &self,
        principal: &Principal,
        store: &str,
        projection: &str,
        req: &StateQuery,
    ) -> Result<Value, Problem> {
        let mut conn = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (row, authority) = self
            .authorized(&mut conn, principal, store, Action::StateList)
            .await?;
        self.authorize(
            principal,
            Action::StateRead,
            resource_of(&row)?,
            &authority.context,
        )
        .await
        .map_err(|_| not_found(&format!("data store {store}")))?;
        let spec: StoreSpec = serde_json::from_value(row.spec.clone()).unwrap_or_default();
        let proj = spec
            .projections
            .get(projection)
            .ok_or_else(|| not_found(&format!("projection {projection}")))?;
        // Aliases whose top-level field the caller cannot see do not exist
        // for it: not as output, filter or sort.
        let visible = |path: &str| {
            authority.fields.as_ref().is_none_or(|fields| {
                fields
                    .iter()
                    .any(|f| f == path.split('.').next().unwrap_or(path))
            })
        };
        let path_of = |alias: &str, allowed: &[String]| -> Result<String, Problem> {
            let path = proj
                .fields
                .get(alias)
                .filter(|p| visible(p))
                .ok_or_else(|| invalid(format!("unknown field {alias}")))?;
            if !allowed.is_empty() && !allowed.iter().any(|a| a == alias) {
                return Err(invalid(format!("{alias} is not a permitted field here")));
            }
            Ok(path.clone())
        };
        let mut filters = Vec::new();
        for f in &req.filter {
            let op = f.op.clone().unwrap_or_else(|| "eq".to_owned());
            if !matches!(
                op.as_str(),
                "eq" | "ne" | "gt" | "gte" | "lt" | "lte" | "exists"
            ) {
                return Err(invalid(format!("unknown operator {op}")));
            }
            filters.push(Filter {
                path: path_of(&f.field, &proj.filter)?,
                op,
                value: f.value.clone(),
            });
        }
        let sort = req
            .sort
            .as_deref()
            .map(|alias| path_of(alias, &proj.sort))
            .transpose()?;
        let limit = req.limit.unwrap_or(50).clamp(1, 100);
        let cursor = req.cursor.as_deref().map(decode_cursor).transpose()?;
        if let Some(c) = &cursor
            && (c["generation"].as_i64() != Some(row.generation)
                || c["projection"].as_str() != Some(projection))
        {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("the projection changed; restart the query"));
        }
        let after = cursor.as_ref().map(|c| {
            (
                c.get("k").cloned().unwrap_or(Value::Null),
                c["id"].as_str().unwrap_or_default().to_owned(),
            )
        });
        let records = rows::query(
            &mut conn,
            &row.org_id,
            store,
            &proj.collection,
            &filters,
            sort.as_deref(),
            req.desc,
            after.as_ref().map(|(k, id)| (k, id.as_str())),
            limit + 1,
        )
        .await
        .map_err(unavailable)?;
        let more = records.len() as i64 > limit;
        let page: Vec<_> = records.into_iter().take(limit as usize).collect();
        let items: Vec<Value> = page
            .iter()
            .map(|r| {
                let data = r.data.clone().unwrap_or(Value::Null);
                let fields: serde_json::Map<String, Value> = proj
                    .fields
                    .iter()
                    .filter(|(_, path)| visible(path))
                    .map(|(alias, path)| (alias.clone(), lookup(&data, path)))
                    .collect();
                json!({"id": r.id, "version": r.version, "fields": fields})
            })
            .collect();
        let next = if more {
            page.last().map(|r| {
                let data = r.data.clone().unwrap_or(Value::Null);
                encode_cursor(&json!({
                    "k": sort.as_deref().map_or(Value::Null, |p| lookup(&data, p)),
                    "id": r.id, "generation": row.generation, "projection": projection,
                }))
            })
        } else {
            None
        };
        conn.commit().await.map_err(unavailable)?;
        Ok(json!({"items": items, "nextCursor": next, "generation": row.generation}))
    }

    /// `PUT /v1/data-stores/{name}/subscriptions`: a machine hears changes
    /// (#25). The caller must read the store and see the machine's host.
    pub async fn subscribe(
        &self,
        principal: &Principal,
        store: &str,
        req: &Subscribe,
    ) -> Result<Value, Problem> {
        let collection = req.collection.clone().unwrap_or_else(|| "*".to_owned());
        if collection != "*" && !rows::valid_name(&collection) {
            return Err(invalid("collection is * or a valid name"));
        }
        let instance = match (&req.session, &req.swarm) {
            (Some(session), None) => {
                let sid: daimyo_types::ids::SessionId =
                    session.parse().map_err(|_| not_found("the session"))?;
                crate::session::Sessions::new(self.deps.clone())
                    .machine(principal, &sid)
                    .await?
                    .instance_id
            }
            (None, Some(swarm)) => {
                let id: daimyo_types::ids::SwarmId =
                    swarm.parse().map_err(|_| not_found("the swarm"))?;
                crate::swarm::Swarms::new(self.deps.clone())
                    .machine(principal, &id)
                    .await?
                    .instance_id
            }
            _ => return Err(invalid("name exactly one of session or swarm")),
        };
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let out = self
            .subscribe_in(&mut tx, principal, store, &collection, &instance)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// Subscribes machine `instance` inside the caller's transaction; the
    /// caller must read the store. `collection` is `*` or a valid name.
    pub(crate) async fn subscribe_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        store: &str,
        collection: &str,
        instance: &str,
    ) -> Result<Value, Problem> {
        if collection != "*" && !rows::valid_name(collection) {
            return Err(invalid("collection is * or a valid name"));
        }
        let kind_read = self.kind_read(&mut *tx, principal, store).await?;
        let (row, _) = self
            .authorized(&mut *tx, principal, store, kind_read)
            .await?;
        rows::subscribe(&mut *tx, &row.org_id, store, collection, instance)
            .await
            .map_err(unavailable)?;
        Ok(json!({"store": store, "collection": collection, "instance": instance}))
    }
}

/// `PUT /v1/data-stores/{name}/subscriptions`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Subscribe {
    /// A session whose machine subscribes.
    #[serde(default)]
    pub session: Option<String>,
    /// A swarm whose machine subscribes.
    #[serde(default)]
    pub swarm: Option<String>,
    /// One collection or document; `*` (default) for all.
    #[serde(default)]
    pub collection: Option<String>,
}

async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    context: &AuthzContext,
) -> Result<(), Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource,
                context: context.clone(),
            },
            None,
        )
        .await
        .map_err(unavailable)?;
    if decision.allowed {
        Ok(())
    } else {
        Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail(format!("{action} is not permitted")))
    }
}

/// Data store upkeep: tombstones expired records under the system
/// identity (each with its version, event and subscriber delivery owed by
/// [`rows::expire`]), every 30 seconds until shutdown.
pub async fn run(deps: Arc<EngineDeps>, shutdown: tokio_util::sync::CancellationToken) {
    loop {
        match deps.store.engine_tx().await {
            Ok(mut tx) => match rows::expire(&mut tx, 500).await {
                Ok(n) => {
                    if let Err(err) = tx.commit().await {
                        tracing::warn!(error = %err, "data store expiry commit");
                    } else if n > 0 {
                        tracing::debug!(expired = n, "data store records expired");
                    }
                }
                Err(err) => tracing::warn!(error = %err, "data store expiry"),
            },
            Err(err) => tracing::warn!(error = %err, "data store upkeep"),
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(std::time::Duration::from_secs(30)) => {}
        }
    }
}

/// The pg_lattice view name of one projection: `[a-z0-9_]`, at most 63
/// bytes, unique per org/store/projection.
pub fn projection_view(org: &str, store: &str, projection: &str) -> String {
    let clean = |s: &str| -> String {
        s.chars()
            .map(|c| {
                let c = c.to_ascii_lowercase();
                if c.is_ascii_alphanumeric() { c } else { '_' }
            })
            .collect()
    };
    let digest =
        hex::encode(&Sha256::digest(format!("{org}\0{store}\0{projection}").as_bytes())[..4]);
    let mut name = format!("{}__{}__{}", clean(org), clean(store), clean(projection));
    name.truncate(63 - 9);
    format!("{name}_{digest}")
}

/// The pg_lattice `fields` of a projection: its aliases, nothing else.
pub fn lattice_fields(projection: &Projection) -> Value {
    Value::Object(
        projection
            .fields
            .iter()
            .map(|(alias, path)| {
                (
                    alias.clone(),
                    json!({"path": path.split('.').collect::<Vec<_>>(), "type": "jsonb"}),
                )
            })
            .collect(),
    )
}

/// With pg_lattice installed, each declared projection becomes a typed view
/// in `daimyo_views` exposing only its aliases; agent database roles read
/// those views and never the JSONB tables (#22).
async fn attach_projections(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    spec: &StoreSpec,
) -> Result<(), Problem> {
    if spec.projections.is_empty() || !cedar::detect(conn).await.lattice {
        return Ok(());
    }
    for (name, projection) in &spec.projections {
        sqlx::query("SELECT daimyo_attach_projection($1, $2, $3, $4, $5)")
            .bind(projection_view(org, store, name))
            .bind(org)
            .bind(store)
            .bind(&projection.collection)
            .bind(lattice_fields(projection))
            .execute(&mut *conn)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

/// With pg_cedar installed the database decides the same call again inside
/// this transaction (#21): sync the org's policy bundle, hold a grant, bind
/// an assertion, `cedar.require`. Installed but without a configured issuer
/// it fails closed. Without the extension the application decision stands
/// alone (plain PostgreSQL, PG17 tests).
pub(crate) async fn db_gate(
    conn: &mut PgConnection,
    principal: &Principal,
    row: &StoreRow,
    context: &AuthzContext,
    action: Action,
) -> Result<(), Problem> {
    db_gate_with(
        conn,
        cedar::Issuer::from_env(),
        principal,
        row,
        context,
        action,
    )
    .await
}

/// [`db_gate`] with the issuer given (INV-AUTH-1 is tested with none).
async fn db_gate_with(
    conn: &mut PgConnection,
    issuer: Option<&cedar::Issuer>,
    principal: &Principal,
    row: &StoreRow,
    context: &AuthzContext,
    action: Action,
) -> Result<(), Problem> {
    if !cedar::detect(conn).await.cedar {
        return Ok(());
    }
    // pg_cedar is installed: the database must decide too. Without an
    // issuer the engine cannot bind an assertion, so the call fails closed
    // rather than skipping the second decision.
    let Some(issuer) = issuer else {
        tracing::error!(
            store = %row.name,
            "pg_cedar is installed but DAIMYO_PG_CEDAR_KEY_FILE is missing or unusable; refusing"
        );
        return Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("database authorization is installed but not configured"));
    };
    cedar::sync_policies(conn, issuer, &row.org_id).await?;
    let access = if principal.workload().is_none() {
        "admin"
    } else if context.stores_write.contains(&row.name) {
        "write"
    } else {
        "read"
    };
    let recipient = format!("{}:{}", row.org_id, principal.sub());
    let grant = cedar::ensure_grant(
        conn,
        issuer,
        &row.org_id,
        &row.name,
        &recipient,
        cedar::actor_kind(principal),
        access,
        row.authority_epoch,
    )
    .await?;
    cedar::bind_and_require(
        conn,
        issuer,
        principal,
        &grant,
        cedar::db_action(action),
        &row.org_id,
        &row.name,
    )
    .await
}

/// [`db_gate`] for one call over several stores of one org: one bind, a
/// `cedar.require` per store (pg_cedar binds once per transaction).
pub(crate) async fn db_gate_all(
    conn: &mut PgConnection,
    principal: &Principal,
    checks: &[(&StoreRow, Action)],
) -> Result<(), Problem> {
    db_gate_all_with(conn, cedar::Issuer::from_env(), principal, checks).await
}

async fn db_gate_all_with(
    conn: &mut PgConnection,
    issuer: Option<&cedar::Issuer>,
    principal: &Principal,
    checks: &[(&StoreRow, Action)],
) -> Result<(), Problem> {
    if !cedar::detect(conn).await.cedar {
        return Ok(());
    }
    let Some(issuer) = issuer else {
        tracing::error!(
            "pg_cedar is installed but DAIMYO_PG_CEDAR_KEY_FILE is missing or unusable; refusing"
        );
        return Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("database authorization is installed but not configured"));
    };
    let org = &checks[0].0.org_id;
    cedar::sync_policies(conn, issuer, org).await?;
    let pairs: Vec<(&str, &str)> = checks
        .iter()
        .map(|(row, action)| (row.name.as_str(), cedar::db_action(*action)))
        .collect();
    cedar::require_all(conn, issuer, principal, org, &pairs).await
}

pub(crate) fn resource_of(row: &StoreRow) -> Result<Resource, Problem> {
    Ok(Resource::DataStore {
        org: OrgName::new(&row.org_id).map_err(unavailable)?,
        project: ProjectName::new(&row.project).map_err(unavailable)?,
        name: row.name.clone(),
        kind: row.kind.clone(),
        owner: row.owner.clone(),
        scope_kind: row.scope_kind.clone(),
        scope_id: row.scope_id.clone(),
    })
}

/// A machine `storeWrite` effect as the API's write request: `put` and
/// `patch` carry the value; `inc`/`dec` carry `{field, by, min, max}`.
fn machine_state_write(op: &str, value: &Value) -> StateWrite {
    let int = |k: &str| value.get(k).and_then(Value::as_i64);
    let counter = matches!(op, "inc" | "dec");
    StateWrite {
        op: Some(op.to_owned()),
        data: if counter { Value::Null } else { value.clone() },
        field: counter
            .then(|| {
                value
                    .get("field")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })
            .flatten(),
        by: counter.then(|| int("by")).flatten(),
        min: counter.then(|| int("min")).flatten(),
        max: counter.then(|| int("max")).flatten(),
        ..Default::default()
    }
}

fn op_of(req: &StateWrite) -> Result<Op, Problem> {
    Ok(match req.op.as_deref().unwrap_or("put") {
        "put" => Op::Put(req.data.clone()),
        "patch" => Op::Patch(req.data.clone()),
        "delete" => Op::Delete,
        op @ ("inc" | "dec") => {
            let by = req.by.unwrap_or(1);
            if by < 0 {
                return Err(invalid("by is positive; use dec to subtract"));
            }
            Op::Inc {
                field: req
                    .field
                    .clone()
                    .ok_or_else(|| invalid(format!("{op} needs field")))?,
                by: if op == "dec" { -by } else { by },
                min: req.min,
                max: req.max,
            }
        }
        "restore" => Op::Restore(
            req.restore_version
                .ok_or_else(|| invalid("restore needs restoreVersion"))?,
        ),
        other => return Err(invalid(format!("unknown op {other}"))),
    })
}

/// Canonical digest of a write for receipt comparison.
fn digest(collection: &str, id: &str, req: &StateWrite) -> String {
    let canonical = json!({
        "v": 1, "collection": collection, "id": id, "op": req.op.as_deref().unwrap_or("put"),
        "data": req.data, "expectedVersion": req.expected_version,
        "restoreVersion": req.restore_version, "ttlSecs": req.ttl_secs,
        "field": req.field, "by": req.by, "min": req.min, "max": req.max,
    });
    hex::encode(Sha256::digest(canonical.to_string().as_bytes()))
}

pub(crate) fn write_problem(err: WriteError) -> Problem {
    match err {
        WriteError::Unavailable => not_found("the data store"),
        WriteError::Missing => not_found("the record"),
        WriteError::Conflict { current } => Problem::new(ProblemKind::Conflict)
            .with_detail("the record changed; reread it")
            .with_extra("code", json!("version_conflict"))
            .with_extra("currentVersion", json!(current)),
        WriteError::RequestReuse => Problem::new(ProblemKind::IdempotencyKeyReused)
            .with_detail("requestId was used for a different operation"),
        WriteError::Bounds { field, value } => Problem::new(ProblemKind::Conflict)
            .with_detail(format!(
                "counter {field} would be {value}, outside its bounds"
            ))
            .with_extra("code", json!("counter_bounds")),
        WriteError::Quota(detail) => Problem::new(ProblemKind::QuotaExceeded).with_detail(detail),
        WriteError::Invalid(detail) => invalid(detail),
        WriteError::Store(err) => unavailable(err),
    }
}

fn lookup(data: &Value, path: &str) -> Value {
    path.split('.')
        .try_fold(data, |v, seg| v.get(seg))
        .cloned()
        .unwrap_or(Value::Null)
}

fn encode_cursor(value: &Value) -> String {
    use base64::Engine;
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
}

fn decode_cursor(cursor: &str) -> Result<Value, Problem> {
    use base64::Engine;
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| invalid("invalid cursor"))?;
    serde_json::from_slice(&bytes).map_err(|_| invalid("invalid cursor"))
}

/// The authority a machine holds over `store`: that of the principal that
/// started it, with the attachments of its host and the stores scoped to
/// its host. Returns the principal, the active store, the authorization
/// context and the top-level fields the host's attachment discloses.
async fn machine_authority(
    conn: &mut PgConnection,
    instance: &daimyo_store::machines::InstanceRow,
    store: &str,
) -> Result<(Principal, StoreRow, AuthzContext, Option<Vec<String>>), Problem> {
    let principal: Principal =
        serde_json::from_value(instance.principal.clone()).map_err(unavailable)?;
    // Resolve before checking authority. A closed branch must never fall
    // back to the parent's physical store.
    let branch: Option<String> = if instance.host_kind == "session" {
        sqlx::query_scalar(
            "SELECT name FROM data_stores WHERE org_id=$1 AND scope_kind='session'
            AND scope_id=$2 AND kind='state' AND fork_of=$3",
        )
        .bind(&instance.org_id)
        .bind(&instance.host_id)
        .bind(store)
        .fetch_optional(&mut *conn)
        .await
        .map_err(unavailable)?
    } else {
        None
    };
    let store = branch.as_deref().unwrap_or(store);
    let row = rows::get(conn, &instance.org_id, store)
        .await
        .map_err(unavailable)?
        .filter(|s| s.state == "active")
        .ok_or_else(|| not_found(&format!("data store {store}")))?;
    let mut context = crate::admission::caller_context(conn, &principal).await;
    let mut fields = None;
    for a in rows::grants(
        conn,
        &instance.org_id,
        &instance.host_kind,
        &instance.host_id,
    )
    .await
    .map_err(unavailable)?
    {
        if a.store == store {
            fields = a.fields.clone();
        }
        if a.access == "write" {
            context.stores_write.push(a.store.clone());
        }
        context.stores.push(a.store);
    }
    // A swarm's machine holds its swarm-scoped stores; a session's machine,
    // the stores scoped to its session.
    if row.scope_kind == instance.host_kind && row.scope_id == instance.host_id {
        context.stores_write.push(row.name.clone());
        context.stores.push(row.name.clone());
    }
    Ok((principal, row, context, fields))
}

/// Reads the record a store wake names, for the machine it wakes (#25).
///
/// A wake carries no data (`{store, collection, key, version, op}`): the
/// host re-checks authoritative state when the machine decides, with the
/// machine's authority at that moment and its attachment's field filter.
/// An attachment narrowed or revoked after the wake was queued therefore
/// discloses nothing it no longer allows. Returns `{version, data}`, or
/// `None` when the machine may not read the store or the record is gone.
pub(crate) async fn machine_read(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &daimyo_store::machines::InstanceRow,
    store: &str,
    collection: &str,
    key: &str,
) -> Result<Option<Value>, Problem> {
    let (principal, row, context, fields) = match machine_authority(conn, instance, store).await {
        Ok(authority) => authority,
        Err(p) if p.kind == ProblemKind::NotFound => return Ok(None),
        Err(p) => return Err(p),
    };
    if row.kind == "doc" {
        return Ok(None);
    }
    match authorize(
        deps,
        &principal,
        Action::StateRead,
        resource_of(&row)?,
        &context,
    )
    .await
    {
        Ok(()) => {}
        Err(p) if matches!(p.kind, ProblemKind::PolicyDenied | ProblemKind::NotFound) => {
            return Ok(None);
        }
        Err(p) => return Err(p),
    }
    let record = rows::record(conn, &row.org_id, &row.name, collection, key)
        .await
        .map_err(unavailable)?
        .filter(|r| r.is_live(Utc::now()));
    Ok(record.map(|r| {
        json!({
            "version": r.version,
            "data": rows::disclose(r.data.as_ref().unwrap_or(&Value::Null), fields.as_deref()),
        })
    }))
}

/// Applies a machine's `storeWrite` in the machine's commit transaction
/// (#26), with the authority of the principal that started the machine and
/// the attachments of its host session. A refusal is returned, never a
/// partial write; the caller runs this in a savepoint.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn machine_write(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    instance: &daimyo_store::machines::InstanceRow,
    store: &str,
    collection: &str,
    key: &str,
    value: &Value,
    op: &str,
    fence: Option<&str>,
    request: &str,
) -> Result<Committed, Problem> {
    let (principal, row, context, fields) = machine_authority(conn, instance, store).await?;
    if row.kind == "doc" {
        // A DocStore changes through patch ops (pg_loro CRDT or keyed
        // stale-read checks); a raw record write would bypass both.
        return Err(invalid(format!(
            "{store} is a DocStore: machines write StateStores only"
        )));
    }
    let op = op_of(&machine_state_write(op, value))?;
    // A machine put is an upsert against the version it sees now.
    let expected = match &op {
        Op::Put(_) => Some(
            rows::record(conn, &row.org_id, &row.name, collection, key)
                .await
                .map_err(unavailable)?
                .filter(|r| r.is_live(Utc::now()))
                .map_or(0, |r| r.version),
        ),
        _ => None,
    };
    let action = match (&op, expected) {
        (Op::Put(_), Some(0)) => Action::StateCreate,
        (Op::Delete, _) => Action::StateDelete,
        (Op::Restore(_), _) => return Err(invalid("machines do not restore")),
        _ => Action::StateUpdate,
    };
    authorize(deps, &principal, action, resource_of(&row)?, &context).await?;
    if let Some(name) = fence {
        // The machine fences with a lease it holds, by its local name.
        let lease = daimyo_store::leases::of_instance(conn, &instance.id)
            .await
            .map_err(unavailable)?
            .into_iter()
            .find(|l| l.holder_name == name && l.status == "held")
            .ok_or_else(|| {
                Problem::new(ProblemKind::Conflict)
                    .with_detail(format!("lease {name} is not held"))
                    .with_extra("code", json!("fenced"))
            })?;
        let token = lease.fencing_token.ok_or_else(|| {
            Problem::new(ProblemKind::Conflict).with_detail(format!("lease {name} has no token"))
        })?;
        check_fence(
            conn,
            &row.org_id,
            &Fence {
                resource: lease.resource,
                fencing_token: token,
            },
        )
        .await?;
    }
    let actor = format!("machine:{}", instance.id);
    let digest = hex::encode(Sha256::digest(
        json!({"collection": collection, "id": key, "op": format!("{op:?}")})
            .to_string()
            .as_bytes(),
    ));
    rows::write(
        conn,
        &rows::Write {
            org: &row.org_id,
            store: &row.name,
            collection,
            id: key,
            op,
            expected_version: expected,
            request_id: Some(request),
            digest: &digest,
            actor: &actor,
            task: None,
            reason: Some("machine storeWrite"),
            expires_at: None,
            fields: fields.as_deref(),
            hop: 1,
        },
    )
    .await
    .map_err(write_problem)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// INV-AUTH-1: with pg_cedar installed and no usable issuer, every
    /// data-store call is refused, never left to the engine's decision.
    /// Runs where the test database has pg_cedar (PG-19 live).
    #[tokio::test]
    async fn an_installed_pg_cedar_without_an_issuer_fails_closed() {
        use sqlx::Connection;
        let Ok(url) = std::env::var("DAIMYO_TEST_DATABASE_URL") else {
            return;
        };
        let db = daimyo_store::TestDatabase::create(&url)
            .await
            .expect("test database");
        let mut conn = PgConnection::connect(&db.url).await.expect("connect");
        if !cedar::detect(&mut conn).await.cedar {
            return;
        }
        let row = StoreRow {
            org_id: "acme".into(),
            name: "ledger".into(),
            kind: "state".into(),
            project: "default".into(),
            scope_kind: "project".into(),
            scope_id: "default".into(),
            owner: "user:o".into(),
            spec: json!({}),
            generation: 0,
            authority_epoch: 1,
            record_count: 0,
            live_bytes: 0,
            state: "active".into(),
            created_at: Utc::now(),
        };
        let principal = Principal::Service {
            org: OrgName::new("acme").unwrap(),
            id: "service:auditor".into(),
        };
        let refused = db_gate_with(
            &mut conn,
            None,
            &principal,
            &row,
            &AuthzContext::default(),
            Action::StateRead,
        )
        .await
        .expect_err("refused without an issuer");
        assert_eq!(refused.kind, ProblemKind::Unavailable);
        let refused = db_gate_all_with(&mut conn, None, &principal, &[(&row, Action::StateRead)])
            .await
            .expect_err("so is a call over several stores");
        assert_eq!(refused.kind, ProblemKind::Unavailable);
        eprintln!("pg_cedar installed: the gate was exercised");
    }

    #[test]
    fn projection_views_are_safe_bounded_and_distinct() {
        let a = projection_view("Acme", "sourcing-quotes", "byPrice");
        assert!(a.len() <= 63);
        assert!(
            a.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        );
        assert_ne!(
            a,
            projection_view("acme", "sourcing_quotes", "byprice"),
            "case and punctuation still differ"
        );
        let long = projection_view(&"o".repeat(80), &"s".repeat(80), "p");
        assert!(long.len() <= 63);
    }

    #[test]
    fn lattice_fields_expose_only_declared_aliases() {
        let p = Projection {
            collection: "quotes".into(),
            fields: [("price".to_owned(), "terms.price".to_owned())].into(),
            filter: vec![],
            sort: vec![],
        };
        assert_eq!(
            lattice_fields(&p),
            json!({"price": {"path": ["terms", "price"], "type": "jsonb"}})
        );
    }

    #[test]
    fn specs_reject_unknown_aliases_and_bad_paths() {
        let mut spec = StoreSpec::default();
        spec.projections.insert(
            "p".into(),
            Projection {
                collection: "c".into(),
                fields: [("a".to_owned(), "x.y".to_owned())].into(),
                filter: vec!["b".into()],
                sort: vec![],
            },
        );
        assert!(spec.validate().is_err());
        spec.projections.get_mut("p").unwrap().filter = vec!["a".into()];
        assert!(spec.validate().is_ok());
        spec.projections.get_mut("p").unwrap().fields =
            [("a".to_owned(), "x..y".to_owned())].into();
        assert!(spec.validate().is_err());
    }

    #[test]
    fn counter_writes_parse_with_direction_and_bounds() {
        let req: StateWrite = serde_json::from_value(json!({
            "op": "dec", "field": "stock.left", "by": 2, "min": 0
        }))
        .unwrap();
        assert_eq!(
            op_of(&req).unwrap(),
            Op::Inc {
                field: "stock.left".into(),
                by: -2,
                min: Some(0),
                max: None
            }
        );
        let bad: StateWrite = serde_json::from_value(json!({"op": "inc"})).unwrap();
        assert!(op_of(&bad).is_err());
    }
}
