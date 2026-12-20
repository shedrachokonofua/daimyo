//! Session-owned StateStore restoration uses the regular write path so
//! versions, receipts, quotas, change notifications and audit stay monotone.
use super::*;

#[derive(Deserialize)]
struct Position(String, String, String, i64, bool, Value, String);

pub(crate) struct Change {
    store: String,
    collection: String,
    id: String,
    version: i64,
    op: Op,
}

fn incompatible() -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail("cannot restore a removed, expired, restricted or incompatible store record")
}

impl DataStores {
    pub(crate) async fn plan_restoration(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        session: &str,
        old: &Value,
        current: &Value,
    ) -> Result<Vec<Change>, Problem> {
        if old == current {
            return Ok(Vec::new());
        }
        let parse = |value: &Value| {
            serde_json::from_value::<Option<Vec<Position>>>(value.clone())
                .map(Option::unwrap_or_default)
                .map_err(unavailable)
        };
        let mut prior = BTreeMap::new();
        for Position(store, collection, id, version, live, expiry, kind) in parse(old)? {
            prior.insert((store, collection, id), (version, live, expiry, kind));
        }
        let mut changes = Vec::new();
        let mut actions = BTreeMap::new();
        for Position(store, collection, id, version, live, expiry, kind) in parse(current)? {
            let previous = prior.remove(&(store.clone(), collection.clone(), id.clone()));
            if previous.as_ref() == Some(&(version, live, expiry.clone(), kind.clone())) {
                continue;
            }
            if kind != "state" || !expiry.is_null() {
                return Err(incompatible());
            }
            let (op, action) = match previous {
                Some((v, true, Value::Null, k)) if live && k == kind && v < version => {
                    (Op::Restore(v), Action::StateRestore)
                }
                None | Some((_, false, Value::Null, _)) if live => {
                    (Op::Delete, Action::StateDelete)
                }
                None | Some((_, false, _, _)) if !live => continue,
                _ => return Err(incompatible()),
            };
            let checks = actions
                .entry(store.clone())
                .or_insert_with(|| vec![Action::StateHistory]);
            if !checks.contains(&action) {
                checks.push(action);
            }
            changes.push(Change {
                store,
                collection,
                id,
                version,
                op,
            });
        }
        if !prior.is_empty() {
            return Err(incompatible());
        }
        let mut authorized = Vec::new();
        for (store, checks) in actions {
            for action in checks {
                let (row, authority) = self
                    .authorized_in_engine(conn, principal, &store, action)
                    .await?;
                if row.scope_kind != "session"
                    || row.scope_id != session
                    || row.kind != "state"
                    || authority.fields.is_some()
                {
                    return Err(incompatible());
                }
                authorized.push((row, action));
            }
        }
        if !authorized.is_empty() {
            let checks = authorized
                .iter()
                .map(|(row, action)| (row, *action))
                .collect::<Vec<_>>();
            db_gate_all(conn, principal, &checks).await?;
        }
        Ok(changes)
    }
}

impl Change {
    pub(crate) async fn apply(
        self,
        conn: &mut PgConnection,
        principal: &Principal,
    ) -> Result<(), Problem> {
        rows::write(
            conn,
            &rows::Write {
                org: principal.org().as_str(),
                store: &self.store,
                collection: &self.collection,
                id: &self.id,
                op: self.op,
                expected_version: Some(self.version),
                request_id: None,
                digest: "",
                actor: &principal.sub(),
                task: principal.task_id().map(|t| t.as_str()),
                reason: Some("execution checkpoint restoration"),
                expires_at: None,
                fields: None,
                hop: 0,
            },
        )
        .await
        .map_err(write_problem)?;
        Ok(())
    }
}

impl DataStores {
    /// Materialize private records through the ordinary store writer. A branch
    /// has its own owner, versions and receipts. Never copy access grants.
    pub(crate) async fn fork_state(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        parent: &str,
        child: &str,
        project: &daimyo_types::ids::ProjectName,
        resources: &Value,
    ) -> Result<(), Problem> {
        let org = principal.org();
        let actor = principal.sub();
        let mut sources = BTreeMap::new();
        if let Some(names) = resources["stateStores"].as_array() {
            for name in names {
                sources.insert(
                    name.as_str().ok_or_else(incompatible)?.to_owned(),
                    Vec::new(),
                );
            }
        }
        let positions: Option<Vec<Position>> =
            serde_json::from_value(resources["records"].clone()).map_err(unavailable)?;
        for pos in positions.into_iter().flatten() {
            if pos.6 == "state" {
                sources.entry(pos.0.clone()).or_default().push(pos);
            }
        }
        if sources.is_empty() {
            return Ok(());
        }
        let ctx = crate::admission::caller_context(conn, principal).await;
        self.authorize(
            principal,
            Action::StoreCreate,
            Resource::Project {
                org: org.clone(),
                project: project.clone(),
            },
            &ctx,
        )
        .await?;
        for (source, records) in sources {
            let (row, access) = self
                .authorized_in_engine(conn, principal, &source, Action::StateHistory)
                .await?;
            if row.kind != "state"
                || row.scope_kind != "session"
                || row.scope_id != parent
                || row.project != project.as_str()
                || access.fields.is_some()
            {
                return Err(incompatible());
            }
            for action in [Action::StateRead, Action::StateList] {
                self.authorize(principal, action, resource_of(&row)?, &access.context)
                    .await?;
            }
            db_gate_all(
                conn,
                principal,
                &[
                    (&row, Action::StateHistory),
                    (&row, Action::StateRead),
                    (&row, Action::StateList),
                ],
            )
            .await?;
            let spec: StoreSpec = serde_json::from_value(row.spec.clone()).map_err(unavailable)?;
            let name = format!("branch-{}", ulid::Ulid::generate());
            if !rows::insert(
                conn,
                &rows::NewStore {
                    org_id: org.as_str(),
                    name: &name,
                    kind: "state",
                    project: project.as_str(),
                    scope_kind: "session",
                    scope_id: child,
                    owner: &actor,
                    spec: &row.spec,
                },
            )
            .await
            .map_err(unavailable)?
            {
                return Err(incompatible());
            }
            attach_projections(conn, org.as_str(), &name, &spec).await?;
            // Keep the original graph's logical name through nested forks.
            sqlx::query("UPDATE data_stores b SET fork_of=coalesce(p.fork_of,p.name)
                FROM data_stores p WHERE b.org_id=$1 AND b.name=$2 AND p.org_id=b.org_id AND p.name=$3")
                .bind(org.as_str()).bind(&name).bind(&source).execute(&mut *conn).await.map_err(unavailable)?;
            let dest = rows::get(conn, org.as_str(), &name)
                .await
                .map_err(unavailable)?
                .ok_or_else(incompatible)?;
            self.authorize(principal, Action::StateCreate, resource_of(&dest)?, &ctx)
                .await?;
            for Position(_, collection, id, version, live, expiry, _) in records {
                if !live {
                    continue;
                }
                let expires_at: Option<chrono::DateTime<Utc>> =
                    serde_json::from_value(expiry).map_err(unavailable)?;
                if expires_at.is_some_and(|t| t <= Utc::now()) {
                    continue;
                }
                let data: Option<Value> = sqlx::query_scalar("SELECT data FROM state_versions
                    WHERE org_id=$1 AND store=$2 AND collection=$3 AND id=$4 AND version=$5 AND data IS NOT NULL")
                    .bind(org.as_str()).bind(&source).bind(&collection).bind(&id).bind(version)
                    .fetch_optional(&mut *conn).await.map_err(unavailable)?;
                rows::write(
                    conn,
                    &rows::Write {
                        org: org.as_str(),
                        store: &name,
                        collection: &collection,
                        id: &id,
                        op: Op::Put(data.ok_or_else(incompatible)?),
                        expected_version: Some(0),
                        request_id: None,
                        digest: "",
                        actor: &actor,
                        task: principal.task_id().map(|t| t.as_str()),
                        reason: Some("execution checkpoint fork"),
                        expires_at,
                        fields: None,
                        hop: 0,
                    },
                )
                .await
                .map_err(write_problem)?;
            }
        }
        Ok(())
    }
}
