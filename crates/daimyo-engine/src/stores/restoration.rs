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
