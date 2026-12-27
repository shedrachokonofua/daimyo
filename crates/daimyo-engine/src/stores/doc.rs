//! DocStore (#23): shared documents agents edit concurrently, with
//! stale-read refusal, fork / diff / merge and an observe feed.
//!
//! Two backends, fixed per store when it is created:
//!
//! * `loro` — with pg_loro installed each document is one Loro CRDT
//!   envelope (`bytea`) in `doc_crdt`. Edits are `loro.patch` JSON ops
//!   (map, list, text, rich text, tree); a writer that names the version it
//!   read is refused with 40001 when the containers it edits changed since
//!   (`stale_read`), otherwise concurrent edits merge. Fork is `loro.fork`,
//!   diff `loro.branch_paths` / `branch_diff`, merge `loro.apply` against
//!   the fork base (40001 on conflicting paths), observe `loro.observe`.
//! * `keys` — on plain PostgreSQL a document is a set of top-level keys,
//!   each a versioned record; ops are `set`, `merge` and `delete` on
//!   `key/sub/path`, the read version is the key-version map, and fork /
//!   diff / merge use per-key base versions.
//!
//! Both backends take bounded atomic counter ops — `{"op":"inc"|"dec",
//! "path", "by", "min", "max"}` — applied under the document's row lock, so
//! concurrent increments never lose an update and a step past a bound is
//! refused, never clamped.

#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;

use base64::Engine;
use daimyo_authz::Action;
use daimyo_store::data_stores::{self as rows, Change, Op, StoreRow};
use daimyo_types::ids::ProjectName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::PgConnection;

use super::{CreateDataStore, DataStores, StoreSpec, cedar, invalid, unavailable, write_problem};

const B64: base64::engine::GeneralPurpose = base64::engine::general_purpose::URL_SAFE_NO_PAD;

/// The backend a new DocStore gets.
pub(crate) async fn backend_for_new(conn: &mut PgConnection) -> Result<&'static str, Problem> {
    if cedar::detect(conn).await.loro {
        let ready: bool = sqlx::query_scalar("SELECT daimyo_ensure_loro()")
            .fetch_one(&mut *conn)
            .await
            .map_err(unavailable)?;
        if ready {
            return Ok("loro");
        }
    }
    Ok("keys")
}

fn backend(row: &StoreRow) -> &str {
    row.spec
        .get("backend")
        .and_then(Value::as_str)
        .unwrap_or("keys")
}

/// `POST /v1/data-stores/{name}/docs/{doc}/patch`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DocPatch {
    /// The edits, applied as one change.
    pub ops: Vec<Value>,
    /// The version the writer read (from a get); edits to anything changed
    /// since are refused unless `onStale` is `merge`.
    #[serde(default)]
    pub read_version: Option<String>,
    /// `error` (default) or `merge`.
    #[serde(default)]
    pub on_stale: Option<String>,
    /// A commit message.
    #[serde(default)]
    pub message: Option<String>,
}

/// `POST /v1/data-stores/{name}/fork`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ForkDoc {
    /// The new store's name.
    pub name: String,
}

/// `POST /v1/data-stores/{fork}/merge`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MergeDoc {
    /// Only report the proposal; change nothing.
    #[serde(default)]
    pub dry_run: bool,
}

fn stale(paths: Vec<String>) -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail("the document changed since it was read; reread it")
        .with_extra("code", json!("stale_read"))
        .with_extra("sqlstate", json!("40001"))
        .with_extra("paths", json!(paths))
}

/// A counter op's fields.
struct Counter {
    path: String,
    by: i64,
    min: Option<i64>,
    max: Option<i64>,
}

fn counter(op: &Value) -> Result<Option<Counter>, Problem> {
    let kind = op.get("op").and_then(Value::as_str).unwrap_or_default();
    if !matches!(kind, "inc" | "dec") {
        return Ok(None);
    }
    let path = op
        .get("path")
        .and_then(Value::as_str)
        .filter(|p| !p.is_empty())
        .ok_or_else(|| invalid(format!("{kind} needs path")))?;
    let by = op
        .get("by")
        .map_or(Some(1), Value::as_i64)
        .ok_or_else(|| invalid("by is an integer"))?;
    if by < 0 {
        return Err(invalid("by is positive; use dec to subtract"));
    }
    Ok(Some(Counter {
        path: path.to_owned(),
        by: if kind == "dec" { -by } else { by },
        min: op.get("min").and_then(Value::as_i64),
        max: op.get("max").and_then(Value::as_i64),
    }))
}

fn segments(path: &str) -> Result<Vec<&str>, Problem> {
    let segs: Vec<&str> = path.split('/').collect();
    if segs.iter().any(|s| s.is_empty()) || !rows::valid_name(segs[0]) {
        return Err(invalid(format!("invalid path {path}")));
    }
    Ok(segs)
}

/// The value at `segs` inside `value`, if any.
fn at<'a>(value: &'a Value, segs: &[&str]) -> Option<&'a Value> {
    segs.iter().try_fold(value, |v, s| v.get(*s))
}

/// Sets (or with `None` removes) the value at `segs`, creating objects.
fn set_at(value: &mut Value, segs: &[&str], new: Option<Value>) -> Result<(), Problem> {
    let (last, parents) = segs.split_last().expect("non-empty path");
    let mut cursor = value;
    for seg in parents {
        if !cursor.is_object() {
            return Err(invalid(format!("{seg} is not an object")));
        }
        cursor = cursor
            .as_object_mut()
            .expect("object")
            .entry((*seg).to_owned())
            .or_insert_with(|| json!({}));
    }
    let Some(obj) = cursor.as_object_mut() else {
        return Err(invalid(format!("{last} has no object parent")));
    };
    match new {
        Some(v) => {
            obj.insert((*last).to_owned(), v);
        }
        None => {
            obj.remove(*last);
        }
    }
    Ok(())
}

/// Applies `keys`-backend ops to a document image (top-level key → value)
/// and returns the keys it touched.
pub fn apply_key_ops(doc: &mut Map<String, Value>, ops: &[Value]) -> Result<Vec<String>, Problem> {
    let mut touched = Vec::new();
    let mut image = Value::Object(std::mem::take(doc));
    let result = (|| {
        for op in ops {
            let kind = op.get("op").and_then(Value::as_str).unwrap_or_default();
            let path = op.get("path").and_then(Value::as_str).unwrap_or_default();
            let segs = segments(path)?;
            match kind {
                "set" => set_at(
                    &mut image,
                    &segs,
                    Some(op.get("value").cloned().unwrap_or(Value::Null)),
                )?,
                "merge" => {
                    let mut current = at(&image, &segs).cloned().unwrap_or_else(|| json!({}));
                    rows::merge_patch(&mut current, op.get("value").unwrap_or(&Value::Null));
                    set_at(&mut image, &segs, Some(current))?;
                }
                "delete" => set_at(&mut image, &segs, None)?,
                "inc" | "dec" => {
                    let c = counter(op)?.expect("counter op");
                    let mut current = at(&image, &segs).cloned().unwrap_or(Value::Null);
                    let mut wrapper = json!({"v": current.take()});
                    rows::increment(&mut wrapper, "v", c.by, c.min, c.max)
                        .map_err(write_problem)?;
                    set_at(&mut image, &segs, Some(wrapper["v"].take()))?;
                }
                other => {
                    return Err(invalid(format!(
                        "{other} needs a CRDT DocStore (pg_loro); this store supports set, merge, delete, inc, dec"
                    )));
                }
            }
            if !touched.iter().any(|t: &String| t == segs[0]) {
                touched.push(segs[0].to_owned());
            }
        }
        Ok(())
    })();
    *doc = match image {
        Value::Object(o) => o,
        _ => Map::new(),
    };
    result.map(|()| touched)
}

/// A `keys` read version: the key → version map, base64url JSON.
pub fn encode_key_version(versions: &BTreeMap<String, i64>) -> String {
    format!(
        "k:{}",
        B64.encode(serde_json::to_vec(versions).unwrap_or_default())
    )
}

/// Decodes a `keys` read version.
pub fn decode_key_version(version: &str) -> Result<BTreeMap<String, i64>, Problem> {
    let body = version
        .strip_prefix("k:")
        .ok_or_else(|| invalid("readVersion belongs to another backend"))?;
    let bytes = B64
        .decode(body)
        .map_err(|_| invalid("invalid readVersion"))?;
    serde_json::from_slice(&bytes).map_err(|_| invalid("invalid readVersion"))
}

/// Keys whose version moved since `read` (absent in `read` means 0).
pub fn stale_keys(
    touched: &[String],
    read: &BTreeMap<String, i64>,
    now: &BTreeMap<String, i64>,
) -> Vec<String> {
    touched
        .iter()
        .filter(|k| read.get(*k).copied().unwrap_or(0) != now.get(*k).copied().unwrap_or(0))
        .cloned()
        .collect()
}

/// Rewrites counter ops into `set` ops against the current document, so
/// pg_loro applies them as one change. Called with the row locked.
fn loro_counters(current: &Value, ops: &[Value]) -> Result<Vec<Value>, Problem> {
    let mut image = current.clone();
    ops.iter()
        .map(|op| match counter(op)? {
            None => Ok(op.clone()),
            Some(c) => {
                let segs: Vec<&str> = c.path.split('/').collect();
                if segs.iter().any(|s| s.is_empty()) {
                    return Err(invalid(format!("invalid path {}", c.path)));
                }
                let mut wrapper = json!({"v": at(&image, &segs).cloned().unwrap_or(Value::Null)});
                let value = rows::increment(&mut wrapper, "v", c.by, c.min, c.max)
                    .map_err(write_problem)?;
                set_at(&mut image, &segs, Some(json!(value)))?;
                Ok(json!({"op": "set", "path": c.path, "value": value}))
            }
        })
        .collect()
}

/// The one root map a daimyo document lives under in its Loro envelope:
/// Loro's top level holds only containers, while a document's top-level
/// keys may be scalars (`decision: "Ship Monday"`).
const LORO_ROOT: &str = "doc";

/// A daimyo op with its path moved under [`LORO_ROOT`].
fn to_loro_op(mut op: Value) -> Value {
    if let Some(path) = op.get("path").and_then(Value::as_str) {
        let rooted = if path.is_empty() {
            LORO_ROOT.to_owned()
        } else {
            format!("{LORO_ROOT}/{path}")
        };
        op["path"] = Value::String(rooted);
    }
    op
}

/// A pg_loro path back in daimyo's terms.
fn from_loro_path(path: &str) -> &str {
    path.strip_prefix(LORO_ROOT)
        .map(|rest| rest.strip_prefix('/').unwrap_or(rest))
        .filter(|_| path == LORO_ROOT || path.starts_with("doc/"))
        .unwrap_or(path)
}

fn loro_error(err: sqlx::Error) -> Problem {
    if let Some(db) = err.as_database_error()
        && db.code().as_deref() == Some("40001")
    {
        let detail = db
            .try_downcast_ref::<sqlx::postgres::PgDatabaseError>()
            .and_then(|e| e.detail().map(str::to_owned))
            .unwrap_or_default();
        let paths = detail
            .strip_prefix("stale paths: ")
            .map(|p| {
                p.split(", ")
                    .map(|p| from_loro_path(p).to_owned())
                    .collect()
            })
            .unwrap_or_default();
        return stale(paths);
    }
    if let Some(db) = err.as_database_error()
        && db.code().as_deref().is_some_and(|c| c.starts_with("22"))
    {
        return invalid(db.message().to_owned());
    }
    unavailable(err)
}

impl DataStores {
    async fn doc_store(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        store: &str,
        action: Action,
    ) -> Result<StoreRow, Problem> {
        let (row, _) = self.authorized(conn, principal, store, action).await?;
        if row.kind != "doc" {
            return Err(invalid(format!("{store} is not a DocStore")));
        }
        Ok(row)
    }

    /// `GET /v1/data-stores/{name}/docs/{doc}`: the document and the
    /// version to pass back as `readVersion`.
    pub async fn doc_get(
        &self,
        principal: &Principal,
        store: &str,
        doc: &str,
    ) -> Result<Value, Problem> {
        if !rows::valid_name(doc) {
            return Err(invalid("invalid document name"));
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = self
            .doc_store(&mut tx, principal, store, Action::DocRead)
            .await?;
        let out = if backend(&row) == "loro" {
            let found: Option<(Value, Vec<u8>, i64)> = sqlx::query_as(
                "SELECT COALESCE(loro.to_jsonb(body)->'doc', '{}'::jsonb), loro.version(body), seq FROM doc_crdt \
                 WHERE org_id = $1 AND store = $2 AND doc = $3",
            )
            .bind(&row.org_id)
            .bind(store)
            .bind(doc)
            .fetch_optional(&mut *tx)
            .await
            .map_err(loro_error)?;
            match found {
                Some((value, version, seq)) => json!({"doc": doc, "value": value,
                    "version": format!("l:{}", B64.encode(version)), "seq": seq, "backend": "loro"}),
                None => {
                    json!({"doc": doc, "value": {}, "version": null, "seq": 0, "backend": "loro"})
                }
            }
        } else {
            let records = rows::document(&mut tx, &row.org_id, store, doc)
                .await
                .map_err(unavailable)?;
            let versions: BTreeMap<String, i64> =
                records.iter().map(|r| (r.id.clone(), r.version)).collect();
            let value: Map<String, Value> = records
                .into_iter()
                .map(|r| (r.id, r.data.unwrap_or(Value::Null)))
                .collect();
            json!({"doc": doc, "value": value, "version": encode_key_version(&versions),
                   "backend": "keys"})
        };
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// `POST /v1/data-stores/{name}/docs/{doc}/patch`: one change.
    pub async fn doc_patch(
        &self,
        principal: &Principal,
        store: &str,
        doc: &str,
        req: &DocPatch,
    ) -> Result<Value, Problem> {
        if !rows::valid_name(doc) {
            return Err(invalid("invalid document name"));
        }
        if req.ops.is_empty() || req.ops.len() > 256 {
            return Err(invalid("a patch has 1 to 256 ops"));
        }
        let on_stale = req.on_stale.as_deref().unwrap_or("error");
        if !matches!(on_stale, "error" | "merge") {
            return Err(invalid("onStale is error or merge"));
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = self
            .doc_store(&mut tx, principal, store, Action::DocWrite)
            .await?;
        let actor = principal.sub();
        let out = if backend(&row) == "loro" {
            self.loro_patch(&mut tx, &row, doc, req, on_stale, &actor)
                .await?
        } else {
            self.keys_patch(&mut tx, &row, doc, req, on_stale, &actor, principal)
                .await?
        };
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    async fn loro_patch(
        &self,
        tx: &mut PgConnection,
        row: &StoreRow,
        doc: &str,
        req: &DocPatch,
        on_stale: &str,
        actor: &str,
    ) -> Result<Value, Problem> {
        let read_version = req
            .read_version
            .as_deref()
            .map(|v| {
                v.strip_prefix("l:")
                    .and_then(|b| B64.decode(b).ok())
                    .ok_or_else(|| invalid("readVersion belongs to another backend"))
            })
            .transpose()?;
        // Lock (or start) the document: counters read and write under it.
        let current: Option<(Value, i64)> = sqlx::query_as(
            "SELECT COALESCE(loro.to_jsonb(body)->'doc', '{}'::jsonb), seq FROM doc_crdt WHERE org_id = $1 AND store = $2 \
             AND doc = $3 FOR UPDATE",
        )
        .bind(&row.org_id)
        .bind(&row.name)
        .bind(doc)
        .fetch_optional(&mut *tx)
        .await
        .map_err(loro_error)?;
        if current.is_none() {
            sqlx::query(
                "INSERT INTO doc_crdt (org_id, store, doc, body) VALUES ($1, $2, $3, loro.new()) \
                 ON CONFLICT DO NOTHING",
            )
            .bind(&row.org_id)
            .bind(&row.name)
            .bind(doc)
            .execute(&mut *tx)
            .await
            .map_err(loro_error)?;
            let limit = row
                .spec
                .pointer("/limits/records")
                .and_then(Value::as_i64)
                .unwrap_or(rows::MAX_RECORDS);
            if row.record_count + 1 > limit {
                return Err(Problem::new(ProblemKind::QuotaExceeded)
                    .with_detail("the store is at its document limit"));
            }
        }
        let ops = loro_counters(
            &current.as_ref().map_or(json!({}), |c| c.0.clone()),
            &req.ops,
        )?
        .into_iter()
        .map(to_loro_op)
        .collect();
        let ops = Value::Array(ops);
        let ops = daimyo_store::jsonb::value(&ops).map_err(|e| invalid(e.to_string()))?;
        let (version, seq, bytes): (Vec<u8>, i64, i64) = sqlx::query_as(
            "UPDATE doc_crdt SET body = loro.patch(body, $4, $5, $6, $7, $8), seq = seq + 1, \
             updated_at = now() WHERE org_id = $1 AND store = $2 AND doc = $3 \
             RETURNING loro.version(body), seq, length(body)::bigint",
        )
        .bind(&row.org_id)
        .bind(&row.name)
        .bind(doc)
        .bind(&*ops)
        .bind(&*daimyo_store::jsonb::text(actor))
        .bind(daimyo_store::jsonb::text_opt(req.message.as_deref()).as_deref())
        .bind(read_version)
        .bind(on_stale)
        .fetch_one(&mut *tx)
        .await
        .map_err(loro_error)?;
        if bytes > rows::MAX_DOC_BYTES as i64 * 16 {
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail("the document is over its size limit"));
        }
        sqlx::query(
            "UPDATE data_stores SET record_count = (SELECT count(*) FROM doc_crdt WHERE org_id = $1 AND store = $2), \
             live_bytes = (SELECT COALESCE(sum(length(body)), 0) FROM doc_crdt WHERE org_id = $1 AND store = $2), \
             updated_at = now() WHERE org_id = $1 AND name = $2",
        )
        .bind(&row.org_id)
        .bind(&row.name)
        .execute(&mut *tx)
        .await
        .map_err(unavailable)?;
        let (event_id, notified) = rows::emit_change(
            tx,
            &Change {
                org: &row.org_id,
                project: &row.project,
                generation: row.generation,
                store: &row.name,
                collection: doc,
                id: "*",
                version: seq,
                op: "patch",
                actor,
                hop: 0,
            },
            ulid::Ulid::generate().to_string(),
        )
        .await
        .map_err(write_problem)?;
        Ok(
            json!({"doc": doc, "version": format!("l:{}", B64.encode(version)), "seq": seq,
                  "eventId": event_id, "notified": notified}),
        )
    }

    #[allow(clippy::too_many_arguments)]
    async fn keys_patch(
        &self,
        tx: &mut PgConnection,
        row: &StoreRow,
        doc: &str,
        req: &DocPatch,
        on_stale: &str,
        actor: &str,
        principal: &Principal,
    ) -> Result<Value, Problem> {
        // Lock the store so a patch's keys commit together.
        rows::lock(tx, &row.org_id, &row.name)
            .await
            .map_err(unavailable)?;
        let records = rows::document(tx, &row.org_id, &row.name, doc)
            .await
            .map_err(unavailable)?;
        let now: BTreeMap<String, i64> =
            records.iter().map(|r| (r.id.clone(), r.version)).collect();
        let mut image: Map<String, Value> = records
            .into_iter()
            .map(|r| (r.id, r.data.unwrap_or(Value::Null)))
            .collect();
        let before = image.clone();
        let touched = apply_key_ops(&mut image, &req.ops)?;
        if let Some(read) = req.read_version.as_deref() {
            let read = decode_key_version(read)?;
            let stale_now = stale_keys(&touched, &read, &now);
            if !stale_now.is_empty() && on_stale == "error" {
                return Err(stale(stale_now));
            }
        }
        let mut versions = now.clone();
        for key in &touched {
            let (op, expected) = match (image.get(key), before.get(key)) {
                (Some(v), _) => (Op::Put(v.clone()), Some(now.get(key).copied().unwrap_or(0))),
                (None, Some(_)) => (Op::Delete, now.get(key).copied()),
                (None, None) => continue,
            };
            let committed = rows::write(
                tx,
                &rows::Write {
                    org: &row.org_id,
                    store: &row.name,
                    collection: doc,
                    id: key,
                    op,
                    expected_version: expected,
                    request_id: None,
                    digest: "",
                    actor,
                    task: principal.task_id().map(|t| t.as_str()),
                    reason: req.message.as_deref(),
                    expires_at: None,
                    fields: None,
                    hop: 0,
                },
            )
            .await
            .map_err(|e| match e {
                rows::WriteError::Conflict { .. } => stale(vec![key.clone()]),
                other => write_problem(other),
            })?;
            if image.contains_key(key) {
                versions.insert(key.clone(), committed.version);
            } else {
                versions.remove(key);
            }
        }
        Ok(json!({"doc": doc, "version": encode_key_version(&versions), "touched": touched}))
    }

    /// `POST /v1/data-stores/{name}/fork`: a new DocStore holding a branch of
    /// every document, owned by the caller.
    pub async fn doc_fork(
        &self,
        principal: &Principal,
        store: &str,
        req: &ForkDoc,
    ) -> Result<StoreRow, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let parent = self
            .doc_store(&mut tx, principal, store, Action::DocFork)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        let spec: StoreSpec = serde_json::from_value(parent.spec.clone()).unwrap_or_default();
        let child = self
            .create(
                principal,
                &CreateDataStore {
                    org: principal.org().clone(),
                    project: ProjectName::new(&parent.project).map_err(unavailable)?,
                    name: req.name.clone(),
                    kind: "doc".to_owned(),
                    scope: Some(parent.scope_kind.clone()),
                    scope_id: Some(parent.scope_id.clone()),
                    spec: StoreSpec {
                        backend: None,
                        ..spec
                    },
                },
            )
            .await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        // A fork keeps its parent's backend.
        sqlx::query("UPDATE data_stores SET spec = $3 WHERE org_id = $1 AND name = $2")
            .bind(&child.org_id)
            .bind(&child.name)
            .bind(&parent.spec)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        if backend(&parent) == "loro" {
            sqlx::query(
                "INSERT INTO doc_crdt (org_id, store, doc, body, base_version, seq) \
                 SELECT org_id, $3, doc, loro.fork(body), loro.version(body), 0 FROM doc_crdt \
                 WHERE org_id = $1 AND store = $2",
            )
            .bind(&parent.org_id)
            .bind(store)
            .bind(&child.name)
            .execute(&mut *tx)
            .await
            .map_err(loro_error)?;
            sqlx::query("UPDATE data_stores SET fork_of = $2 WHERE org_id = $1 AND name = $3")
                .bind(&parent.org_id)
                .bind(store)
                .bind(&child.name)
                .execute(&mut *tx)
                .await
                .map_err(unavailable)?;
        } else {
            rows::fork_records(
                &mut tx,
                &parent.org_id,
                store,
                &child.name,
                &principal.sub(),
            )
            .await
            .map_err(unavailable)?;
        }
        let row = rows::get(&mut tx, &child.org_id, &child.name)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| unavailable("fork vanished"))?;
        tx.commit().await.map_err(unavailable)?;
        Ok(row)
    }

    async fn fork_pair(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        fork: &str,
        parent_action: Action,
    ) -> Result<(StoreRow, StoreRow), Problem> {
        // Both stores are decided in the engine first, then together in the
        // database (one pg_cedar bind per transaction).
        let (child, _) = self
            .authorized_in_engine(conn, principal, fork, Action::DocRead)
            .await?;
        if child.kind != "doc" {
            return Err(invalid(format!("{fork} is not a DocStore")));
        }
        let parent_name: Option<String> =
            sqlx::query_scalar("SELECT fork_of FROM data_stores WHERE org_id = $1 AND name = $2")
                .bind(&child.org_id)
                .bind(fork)
                .fetch_one(&mut *conn)
                .await
                .map_err(unavailable)?;
        let parent_name = parent_name.ok_or_else(|| invalid(format!("{fork} is not a fork")))?;
        let (parent, _) = self
            .authorized_in_engine(conn, principal, &parent_name, parent_action)
            .await?;
        super::db_gate_all(
            conn,
            principal,
            &[(&child, Action::DocRead), (&parent, parent_action)],
        )
        .await?;
        Ok((child, parent))
    }

    /// `GET /v1/data-stores/{fork}/diff`: what the fork changed, and which
    /// of those changes collide with parent edits made since the fork.
    pub async fn doc_diff(&self, principal: &Principal, fork: &str) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (child, parent) = self
            .fork_pair(&mut tx, principal, fork, Action::DocRead)
            .await?;
        let out = diff(&mut tx, &child, &parent).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// `POST /v1/data-stores/{fork}/merge`: proposes (dry run) or applies
    /// the fork's changes to its parent. A conflicting change refuses the
    /// whole merge with 40001-style `stale_read`.
    pub async fn doc_merge(
        &self,
        principal: &Principal,
        fork: &str,
        req: &MergeDoc,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let (child, parent) = self
            .fork_pair(&mut tx, principal, fork, Action::DocMerge)
            .await?;
        rows::lock(&mut tx, &parent.org_id, &parent.name)
            .await
            .map_err(unavailable)?;
        let proposal = diff(&mut tx, &child, &parent).await?;
        let conflicts: Vec<String> = proposal["changes"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|c| c["conflict"].as_bool() == Some(true))
            .flat_map(|c| {
                let doc = c["doc"].as_str().unwrap_or_default().to_owned();
                let mut paths: Vec<String> = c["conflictPaths"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(|p| format!("{doc}/{p}"))
                    .collect();
                if paths.is_empty() {
                    paths.push(match c["key"].as_str() {
                        Some(k) => format!("{doc}/{k}"),
                        None => doc,
                    });
                }
                paths
            })
            .collect();
        if req.dry_run {
            tx.commit().await.map_err(unavailable)?;
            return Ok(json!({"proposal": proposal, "conflicts": conflicts, "applied": false}));
        }
        if !conflicts.is_empty() {
            return Err(stale(conflicts));
        }
        let actor = principal.sub();
        let mut merged = 0usize;
        if backend(&parent) == "loro" {
            merged = sqlx::query_scalar::<_, i64>(
                "WITH applied AS ( \
                   INSERT INTO doc_crdt (org_id, store, doc, body, seq) \
                   SELECT f.org_id, $3, f.doc, \
                          CASE WHEN p.body IS NULL THEN loro.merge(loro.new(), f.body) \
                               ELSE loro.apply(p.body, loro.branch_diff(p.body, f.body), f.base_version, 'error') END, \
                          COALESCE(p.seq, 0) + 1 \
                   FROM doc_crdt f LEFT JOIN doc_crdt p ON p.org_id = f.org_id AND p.store = $3 AND p.doc = f.doc \
                   WHERE f.org_id = $1 AND f.store = $2 \
                     AND (p.body IS NULL OR loro.version_cmp(loro.version(f.body), f.base_version) <> 0) \
                   ON CONFLICT (org_id, store, doc) DO UPDATE SET body = EXCLUDED.body, seq = EXCLUDED.seq, \
                     updated_at = now() \
                   RETURNING doc, body) \
                 SELECT count(*) FROM applied",
            )
            .bind(&child.org_id)
            .bind(&child.name)
            .bind(&parent.name)
            .fetch_one(&mut *tx)
            .await
            .map_err(loro_error)? as usize;
            // The fork is now based on the merged parent.
            sqlx::query(
                "UPDATE doc_crdt f SET base_version = loro.version(p.body) FROM doc_crdt p \
                 WHERE f.org_id = $1 AND f.store = $2 AND p.org_id = f.org_id AND p.store = $3 AND p.doc = f.doc",
            )
            .bind(&child.org_id)
            .bind(&child.name)
            .bind(&parent.name)
            .execute(&mut *tx)
            .await
            .map_err(loro_error)?;
        } else {
            for change in proposal["changes"].as_array().into_iter().flatten() {
                let doc = change["doc"].as_str().unwrap_or_default();
                let key = change["key"].as_str().unwrap_or_default();
                let parent_version = change["parentVersion"].as_i64();
                let op = match change.get("value") {
                    Some(Value::Null) | None => {
                        if parent_version.is_none() {
                            continue;
                        }
                        Op::Delete
                    }
                    Some(v) => Op::Put(v.clone()),
                };
                let committed = rows::write(
                    &mut tx,
                    &rows::Write {
                        org: &parent.org_id,
                        store: &parent.name,
                        collection: doc,
                        id: key,
                        op,
                        expected_version: Some(parent_version.unwrap_or(0)),
                        request_id: None,
                        digest: "",
                        actor: &actor,
                        task: principal.task_id().map(|t| t.as_str()),
                        reason: Some("merge"),
                        expires_at: None,
                        fields: None,
                        hop: 0,
                    },
                )
                .await
                .map_err(|e| match e {
                    rows::WriteError::Conflict { .. } => stale(vec![format!("{doc}/{key}")]),
                    other => write_problem(other),
                })?;
                rows::rebase(
                    &mut tx,
                    &child.org_id,
                    &child.name,
                    doc,
                    key,
                    Some(committed.version),
                )
                .await
                .map_err(unavailable)?;
                merged += 1;
            }
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(json!({"proposal": proposal, "conflicts": [], "applied": true, "merged": merged}))
    }

    /// `GET /v1/data-stores/{name}/docs/{doc}/changes?after=`: committed
    /// changes after a cursor (pg_loro's journal, or the key versions).
    pub async fn doc_observe(
        &self,
        principal: &Principal,
        store: &str,
        doc: &str,
        after: Option<&str>,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = self
            .doc_store(&mut tx, principal, store, Action::DocRead)
            .await?;
        let out = if backend(&row) == "loro" {
            let after: i64 = after
                .map_or(Ok(0), str::parse)
                .map_err(|_| invalid("after is a sequence number"))?;
            let changes: Vec<Value> = sqlx::query_scalar(
                "SELECT to_jsonb(j) - 'update' - 'snapshot' FROM doc_crdt d, \
                 LATERAL loro.observe(loro.doc_id(d.body), $4, 100) j \
                 WHERE d.org_id = $1 AND d.store = $2 AND d.doc = $3",
            )
            .bind(&row.org_id)
            .bind(store)
            .bind(doc)
            .bind(after)
            .fetch_all(&mut *tx)
            .await
            .map_err(loro_error)?;
            let next = changes
                .last()
                .and_then(|c| c["seq"].as_i64())
                .unwrap_or(after);
            json!({"changes": changes, "next": next.to_string()})
        } else {
            let after: i64 = after
                .map_or(Ok(0), str::parse)
                .map_err(|_| invalid("after is a cursor"))?;
            let changes: Vec<Value> = sqlx::query_scalar(
                "SELECT jsonb_build_object('key', id, 'version', version, 'op', op, 'actor', actor, \
                   'at', recorded_at, 'cursor', (extract(epoch FROM recorded_at) * 1000000)::bigint) \
                 FROM state_versions WHERE org_id = $1 AND store = $2 AND collection = $3 \
                   AND (extract(epoch FROM recorded_at) * 1000000)::bigint > $4 \
                 ORDER BY recorded_at, id, version LIMIT 100",
            )
            .bind(&row.org_id)
            .bind(store)
            .bind(doc)
            .bind(after)
            .fetch_all(&mut *tx)
            .await
            .map_err(unavailable)?;
            let next = changes
                .last()
                .and_then(|c| c["cursor"].as_i64())
                .unwrap_or(after);
            json!({"changes": changes, "next": next.to_string()})
        };
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }
}

async fn diff(
    conn: &mut PgConnection,
    child: &StoreRow,
    parent: &StoreRow,
) -> Result<Value, Problem> {
    if backend(parent) == "loro" {
        let changes: Vec<Value> = sqlx::query_scalar(
            "SELECT jsonb_build_object('doc', f.doc, \
               'paths', COALESCE((SELECT jsonb_agg(regexp_replace(x::text, '^doc(/|$)', '')) FROM loro.branch_paths(COALESCE(p.body, loro.new()), f.body) x), '[]'), \
               'conflictPaths', CASE WHEN p.body IS NULL OR f.base_version IS NULL THEN '[]'::jsonb ELSE \
                 COALESCE((SELECT jsonb_agg(regexp_replace(x::text, '^doc(/|$)', '')) FROM loro.stale_paths(p.body, f.base_version, \
                   loro.branch_diff(p.body, f.body)) x), '[]') END, \
               'conflict', p.body IS NOT NULL AND f.base_version IS NOT NULL AND EXISTS ( \
                 SELECT FROM loro.stale_paths(p.body, f.base_version, loro.branch_diff(p.body, f.body))), \
               'new', p.body IS NULL) \
             FROM doc_crdt f LEFT JOIN doc_crdt p ON p.org_id = f.org_id AND p.store = $3 AND p.doc = f.doc \
             WHERE f.org_id = $1 AND f.store = $2 \
               AND (p.body IS NULL OR f.base_version IS NULL \
                    OR loro.version_cmp(loro.version(f.body), f.base_version) <> 0) \
             ORDER BY f.doc",
        )
        .bind(&child.org_id)
        .bind(&child.name)
        .bind(&parent.name)
        .fetch_all(&mut *conn)
        .await
        .map_err(loro_error)?;
        return Ok(json!({"fork": child.name, "parent": parent.name, "changes": changes}));
    }
    let changes = rows::diff(conn, &child.org_id, &child.name, &parent.name)
        .await
        .map_err(unavailable)?;
    Ok(json!({"fork": child.name, "parent": parent.name, "changes": changes}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_ops_edit_nested_paths_and_report_touched_keys() {
        let mut doc: Map<String, Value> =
            serde_json::from_value(json!({"plan": {"owner": "a"}, "n": 1})).unwrap();
        let touched = apply_key_ops(
            &mut doc,
            &[
                json!({"op": "set", "path": "plan/owner", "value": "b"}),
                json!({"op": "merge", "path": "plan", "value": {"due": "fri", "owner": null}}),
                json!({"op": "delete", "path": "n"}),
            ],
        )
        .unwrap();
        assert_eq!(Value::Object(doc), json!({"plan": {"due": "fri"}}));
        assert_eq!(touched, vec!["plan".to_owned(), "n".to_owned()]);
    }

    #[test]
    fn key_counters_are_bounded_and_crdt_ops_need_loro() {
        let mut doc: Map<String, Value> =
            serde_json::from_value(json!({"budget": {"left": 1}})).unwrap();
        apply_key_ops(&mut doc, &[json!({"op": "dec", "path": "budget/left"})]).unwrap();
        assert_eq!(doc["budget"]["left"], json!(0));
        let err = apply_key_ops(
            &mut doc,
            &[json!({"op": "dec", "path": "budget/left", "min": 0})],
        )
        .unwrap_err();
        assert_eq!(err.kind, ProblemKind::Conflict);
        assert_eq!(
            doc["budget"]["left"],
            json!(0),
            "a refused patch leaves the image unchanged in effect"
        );
        let err = apply_key_ops(
            &mut doc,
            &[json!({"op": "text_insert", "path": "t", "text": "x"})],
        )
        .unwrap_err();
        assert!(err.detail.unwrap_or_default().contains("pg_loro"));
    }

    #[test]
    fn loro_paths_live_under_one_root_map() {
        assert_eq!(
            to_loro_op(json!({"op": "set", "path": "decision", "value": 1})),
            json!({"op": "set", "path": "doc/decision", "value": 1})
        );
        assert_eq!(
            to_loro_op(json!({"op": "merge", "path": ""}))["path"],
            "doc"
        );
        assert_eq!(from_loro_path("doc/votes/yes"), "votes/yes");
        assert_eq!(from_loro_path("doc"), "");
        assert_eq!(from_loro_path("docs/x"), "docs/x");
    }

    #[test]
    fn stale_reads_are_per_touched_key() {
        let read: BTreeMap<String, i64> = [("a".to_owned(), 1), ("b".to_owned(), 2)].into();
        let now: BTreeMap<String, i64> = [
            ("a".to_owned(), 1),
            ("b".to_owned(), 3),
            ("c".to_owned(), 1),
        ]
        .into();
        assert!(stale_keys(&["a".into()], &read, &now).is_empty());
        assert_eq!(
            stale_keys(&["b".into(), "c".into()], &read, &now),
            vec!["b".to_owned(), "c".to_owned()]
        );
        let v = encode_key_version(&read);
        assert_eq!(decode_key_version(&v).unwrap(), read);
        assert!(
            decode_key_version("l:AAAA").is_err(),
            "a loro version is not a key version"
        );
    }

    #[test]
    fn loro_counters_become_sets_against_the_locked_document() {
        let current = json!({"votes": {"yes": 2}});
        let ops = loro_counters(
            &current,
            &[
                json!({"op": "inc", "path": "votes/yes", "by": 2}),
                json!({"op": "inc", "path": "votes/yes"}),
                json!({"op": "text_append", "path": "log", "text": "x"}),
            ],
        )
        .unwrap();
        assert_eq!(
            ops[0],
            json!({"op": "set", "path": "votes/yes", "value": 4})
        );
        assert_eq!(
            ops[1],
            json!({"op": "set", "path": "votes/yes", "value": 5}),
            "ops see earlier ops"
        );
        assert_eq!(ops[2]["op"], "text_append");
        assert!(
            loro_counters(
                &current,
                &[json!({"op": "inc", "path": "votes/yes", "max": 2})]
            )
            .is_err()
        );
    }
}
