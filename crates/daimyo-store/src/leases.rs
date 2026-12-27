//! Fenced leases held by machine instances (roadmap #16).
//!
//! Grants are serialized per scope with a transaction-scoped advisory lock,
//! so two acquirers never both see a free resource. A resource conflicts
//! with itself and with any resource it is a `/`-prefix of (or that is a
//! prefix of it): `repo/main` conflicts with `repo` and `repo/main/x`.
//! Every grant takes a new value of a global sequence: the fencing token a
//! protected system compares to refuse a stale holder.

use chrono::{DateTime, Utc};
use sqlx::Row;
use sqlx::postgres::{PgConnection, PgRow};

use crate::error::Result;
use daimyo_kernel::lease::{Claim, Mode};

/// One lease or waiter.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LeaseRow {
    /// Id.
    pub id: String,
    /// Org.
    pub org_id: String,
    /// `org`, `project`, `swarm` or `group`.
    pub scope_kind: String,
    /// The org, project or swarm id, or the group's name.
    pub scope_id: String,
    /// The resource key.
    pub resource: String,
    /// `exclusive`, `shared` or `capacity`.
    pub mode: String,
    /// The capacity of a `capacity` lease.
    pub capacity: Option<i32>,
    /// The holding machine instance.
    pub holder_instance: String,
    /// The holder's local name for it.
    pub holder_name: String,
    /// `turn`, `state` or `run`.
    pub release_on: String,
    /// `held` or `waiting`.
    pub status: String,
    /// The fencing token of a grant.
    pub fencing_token: Option<i64>,
    /// TTL.
    pub ttl_secs: Option<i64>,
    /// Expiry of a held lease.
    pub expires_at: Option<DateTime<Utc>>,
    /// Requested.
    pub created_at: DateTime<Utc>,
    /// Granted.
    pub granted_at: Option<DateTime<Utc>>,
}

macro_rules! lease_columns {
    () => {
        "id, org_id, scope_kind, scope_id, resource, mode, capacity, holder_instance, holder_name, \
         release_on, status, fencing_token, ttl_secs, expires_at, created_at, granted_at"
    };
}

fn lease(row: PgRow) -> Result<LeaseRow> {
    Ok(LeaseRow {
        id: row.try_get("id")?,
        org_id: row.try_get("org_id")?,
        scope_kind: row.try_get("scope_kind")?,
        scope_id: row.try_get("scope_id")?,
        resource: row.try_get("resource")?,
        mode: row.try_get("mode")?,
        capacity: row.try_get("capacity")?,
        holder_instance: row.try_get("holder_instance")?,
        holder_name: row.try_get("holder_name")?,
        release_on: row.try_get("release_on")?,
        status: row.try_get("status")?,
        fencing_token: row.try_get("fencing_token")?,
        ttl_secs: row.try_get("ttl_secs")?,
        expires_at: row.try_get("expires_at")?,
        created_at: row.try_get("created_at")?,
        granted_at: row.try_get("granted_at")?,
    })
}

/// A lease request.
#[derive(Clone, Debug, PartialEq)]
pub struct Request {
    /// Id.
    pub id: String,
    /// Org.
    pub org_id: String,
    /// Scope kind.
    pub scope_kind: String,
    /// Scope id.
    pub scope_id: String,
    /// Resource.
    pub resource: String,
    /// Mode.
    pub mode: String,
    /// Capacity.
    pub capacity: Option<i32>,
    /// Holder.
    pub holder_instance: String,
    /// Holder's name for it.
    pub holder_name: String,
    /// Release trigger.
    pub release_on: String,
    /// TTL.
    pub ttl_secs: Option<i64>,
}

/// Whether two resource keys conflict (equal, or one a `/`-prefix of the other).
pub fn conflicts(a: &str, b: &str) -> bool {
    daimyo_kernel::lease::conflicts(a, b)
}

/// The kernel's view of a lease row (`None` for an unknown mode).
fn claim<'a>(mode: &str, resource: &'a str, capacity: Option<i32>) -> Option<Claim<'a>> {
    Some(Claim {
        mode: Mode::parse(mode)?,
        resource,
        capacity,
    })
}

/// Whether `want` can be granted beside `held` (all held in its scope).
/// An unknown mode, requested or held, is never granted beside.
pub fn grantable(
    want_mode: &str,
    want_resource: &str,
    want_capacity: Option<i32>,
    held: &[LeaseRow],
) -> bool {
    let Some(want) = claim(want_mode, want_resource, want_capacity) else {
        return false;
    };
    let Some(held) = held
        .iter()
        .map(|h| claim(&h.mode, &h.resource, h.capacity))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    daimyo_kernel::lease::grantable(&want, &held)
}

/// Serializes every change to one scope's leases (acquire, promote,
/// release, expiry) for the rest of the transaction. Re-entrant within it.
pub(crate) async fn lock_scope(
    conn: &mut PgConnection,
    org: &str,
    kind: &str,
    id: &str,
) -> Result<()> {
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 16))")
        .bind(format!("lease:{org}:{kind}:{id}"))
        .execute(conn)
        .await?;
    Ok(())
}

async fn held_in(
    conn: &mut PgConnection,
    org: &str,
    kind: &str,
    id: &str,
) -> Result<Vec<LeaseRow>> {
    sqlx::query(concat!(
        "SELECT ",
        lease_columns!(),
        " FROM leases WHERE org_id = $1 AND scope_kind = $2 AND scope_id = $3 AND status = 'held'"
    ))
    .bind(org)
    .bind(kind)
    .bind(id)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(lease)
    .collect()
}

pub(crate) async fn grant(conn: &mut PgConnection, id: &str) -> Result<LeaseRow> {
    lease(
        sqlx::query(concat!(
            "UPDATE leases SET status = 'held', fencing_token = nextval('lease_fencing_tokens'), \
             granted_at = now(), expires_at = CASE WHEN ttl_secs IS NULL THEN NULL \
             ELSE now() + make_interval(secs => ttl_secs) END WHERE id = $1 RETURNING ",
            lease_columns!()
        ))
        .bind(id)
        .fetch_one(conn)
        .await?,
    )
}

/// Requests a lease: granted at once when nothing conflicts and no earlier
/// waiter is queued for a conflicting resource, else queued. A repeated
/// request under the same holder name returns the existing row.
pub async fn acquire(conn: &mut PgConnection, req: &Request) -> Result<LeaseRow> {
    let resource = crate::jsonb::text(&req.resource);
    let holder_name = crate::jsonb::text(&req.holder_name);
    lock_scope(conn, &req.org_id, &req.scope_kind, &req.scope_id).await?;
    if let Some(existing) = sqlx::query(concat!(
        "SELECT ",
        lease_columns!(),
        " FROM leases WHERE holder_instance = $1 AND holder_name = $2"
    ))
    .bind(&req.holder_instance)
    .bind(holder_name.as_ref())
    .fetch_optional(&mut *conn)
    .await?
    {
        return lease(existing);
    }
    sqlx::query(
        "INSERT INTO leases (id, org_id, scope_kind, scope_id, resource, mode, capacity, \
         holder_instance, holder_name, release_on, status, ttl_secs) \
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'waiting',$11)",
    )
    .bind(&req.id)
    .bind(&req.org_id)
    .bind(&req.scope_kind)
    .bind(&req.scope_id)
    .bind(resource.as_ref())
    .bind(&req.mode)
    .bind(req.capacity)
    .bind(&req.holder_instance)
    .bind(holder_name.as_ref())
    .bind(&req.release_on)
    .bind(req.ttl_secs)
    .execute(&mut *conn)
    .await?;
    // An acquisition must not silently promote *other* waiters before
    // the release reconciler can send their grant notifications.
    let rows = in_scope(conn, &req.org_id, &req.scope_kind, &req.scope_id).await?;
    let (held, waiting): (Vec<_>, Vec<_>) = rows.into_iter().partition(|l| l.status == "held");
    if !waiting
        .iter()
        .any(|l| l.id != req.id && conflicts(&l.resource, &resource))
        && grantable(&req.mode, &resource, req.capacity, &held)
    {
        return grant(conn, &req.id).await;
    }
    lease(
        sqlx::query(concat!(
            "SELECT ",
            lease_columns!(),
            " FROM leases WHERE id=$1"
        ))
        .bind(&req.id)
        .fetch_one(conn)
        .await?,
    )
}

/// Try an exclusive lease for one workflow step. The workflow row is
/// locked before its scope, so a concurrent close cannot leave a late grant.
/// Busy steps use workflow retries, never a second queue of workflow waiters.
pub async fn acquire_for_run(
    conn: &mut PgConnection,
    run: &str,
    path: &str,
    resource: &str,
) -> Result<Option<LeaseRow>> {
    acquire_for_workflow(
        conn,
        run,
        path,
        resource,
        daimyo_types::crd::WorkflowLeaseRelease::Run,
    )
    .await
}

/// Acquire or re-enter a grant at exactly the declared path, resource and
/// lifetime. Re-entering a transferred grant never issues a fresh fence.
pub async fn acquire_for_workflow(
    conn: &mut PgConnection,
    run: &str,
    path: &str,
    resource: &str,
    release: daimyo_types::crd::WorkflowLeaseRelease,
) -> Result<Option<LeaseRow>> {
    let resource = crate::jsonb::text(resource);
    let resource = resource.as_ref();
    let (org, project): (String, String) = sqlx::query_as(
        "SELECT org_id,project FROM workflow_runs WHERE id=$1 AND state='running' FOR UPDATE",
    )
    .bind(run)
    .fetch_one(&mut *conn)
    .await?;
    lock_scope(conn, &org, "project", &project).await?;
    let rows = in_scope(conn, &org, "project", &project).await?;
    let holder = format!("workflow:{run}");
    if let Some(row) = rows
        .iter()
        .find(|l| l.holder_instance == holder && l.holder_name == path)
    {
        return Ok(
            (row.resource == resource && row.release_on == release.as_str()).then(|| row.clone()),
        );
    }
    if !grantable("exclusive", resource, None, &rows) {
        return Ok(None);
    }
    let id = ulid::Ulid::generate().to_string();
    sqlx::query("INSERT INTO leases
        (id,org_id,scope_kind,scope_id,resource,mode,holder_instance,holder_run_id,holder_name,release_on,status)
        VALUES ($1,$2,'project',$3,$4,'exclusive',$5,$6,$7,$8,'waiting')")
        .bind(&id).bind(org).bind(project).bind(resource).bind(holder).bind(run).bind(path).bind(release.as_str())
        .execute(&mut *conn).await?;
    grant(conn, &id).await.map(Some)
}

/// Consume release notices in the same transaction as promotion and delivery.
async fn workflow_releases(conn: &mut PgConnection) -> Result<Vec<(String, String, String)>> {
    Ok(sqlx::query_as("DELETE FROM workflow_lease_releases WHERE lease_id IN
        (SELECT lease_id FROM workflow_lease_releases ORDER BY lease_id LIMIT 64 FOR UPDATE SKIP LOCKED)
        RETURNING org_id,'project'::text,project").fetch_all(conn).await?)
}

/// Grants waiters of a scope in FIFO order while they fit. A waiter never
/// jumps an earlier conflicting waiter (no starvation of exclusives).
/// Returns the grants made.
pub async fn promote(
    conn: &mut PgConnection,
    org: &str,
    kind: &str,
    id: &str,
) -> Result<Vec<LeaseRow>> {
    lock_scope(conn, org, kind, id).await?;
    let held = held_in(conn, org, kind, id).await?;
    let waiting: Vec<LeaseRow> = sqlx::query(concat!(
        "SELECT ",
        lease_columns!(),
        " FROM leases WHERE org_id = $1 AND scope_kind = $2 AND scope_id = $3 \
         AND status = 'waiting' ORDER BY created_at, id"
    ))
    .bind(org)
    .bind(kind)
    .bind(id)
    .fetch_all(&mut *conn)
    .await?
    .into_iter()
    .map(lease)
    .collect::<Result<_>>()?;
    // The kernel picks the waiters (FIFO, no overtaking). The CHECK
    // constraint admits only known modes; any other row is left out.
    let held_claims: Vec<Claim<'_>> = held
        .iter()
        .filter_map(|h| claim(&h.mode, &h.resource, h.capacity))
        .collect();
    let (ids, waiting_claims): (Vec<&str>, Vec<Claim<'_>>) = waiting
        .iter()
        .filter_map(|w| Some((w.id.as_str(), claim(&w.mode, &w.resource, w.capacity)?)))
        .unzip();
    let chosen: Vec<String> = daimyo_kernel::lease::promotion(&held_claims, &waiting_claims)
        .into_iter()
        .map(|i| ids[i].to_owned())
        .collect();
    let mut granted = Vec::new();
    for id in chosen {
        granted.push(grant(conn, &id).await?);
    }
    Ok(granted)
}

/// Releases leases of an instance — all of them, or those named, or those
/// bound to a release trigger — and returns them (so waiters can be woken).
pub async fn release(
    conn: &mut PgConnection,
    instance: &str,
    name: Option<&str>,
    release_on: Option<&str>,
) -> Result<Vec<LeaseRow>> {
    let name = crate::jsonb::text_opt(name);
    let name = name.as_deref();
    let scopes: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT DISTINCT org_id, scope_kind, scope_id FROM leases WHERE holder_instance = $1 \
         AND ($2::text IS NULL OR holder_name = $2) AND ($3::text IS NULL OR release_on = $3)",
    )
    .bind(instance)
    .bind(name)
    .bind(release_on)
    .fetch_all(&mut *conn)
    .await?;
    lock_scopes(conn, scopes).await?;
    sqlx::query(concat!(
        "DELETE FROM leases WHERE holder_instance = $1 AND ($2::text IS NULL OR holder_name = $2) \
         AND ($3::text IS NULL OR release_on = $3) RETURNING ",
        lease_columns!()
    ))
    .bind(instance)
    .bind(name)
    .bind(release_on)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(lease)
    .collect()
}

/// Resolve a machine-local grant at scheduling and again at dispatch.
/// A later acquisition of the same name has a different token.
pub async fn active_token(
    conn: &mut PgConnection,
    instance: &str,
    name: &str,
) -> Result<Option<i64>> {
    Ok(sqlx::query_scalar(
        "SELECT fencing_token FROM leases
        WHERE holder_instance=$1 AND holder_name=$2 AND status='held' AND fencing_token IS NOT NULL
          AND (expires_at IS NULL OR expires_at>clock_timestamp())",
    )
    .bind(instance)
    .bind(crate::jsonb::text(name).as_ref())
    .fetch_optional(conn)
    .await?)
}

/// Locks the held lease a fenced write names (`FOR SHARE`) until the
/// writer commits, so a release or expiry waits for the write, and a write
/// behind a release re-reads the row and finds it gone (INV-LEASE-5).
/// Returns whether a lease on `resource` is held with exactly `token`.
pub async fn lock_fence(
    conn: &mut PgConnection,
    org: &str,
    resource: &str,
    token: i64,
) -> Result<bool> {
    let held: Option<i64> = sqlx::query_scalar(
        "SELECT fencing_token FROM leases WHERE org_id = $1 AND resource = $2 \
         AND fencing_token = $3 AND status = 'held' FOR SHARE",
    )
    .bind(org)
    .bind(crate::jsonb::text(resource).as_ref())
    .bind(token)
    .fetch_optional(conn)
    .await?;
    Ok(held.is_some())
}

/// The host of the machine instance holding the lease on `resource` with
/// exactly `token`: `("session", <session id>)` or `("swarm", <swarm id>)`,
/// or `None` when no unexpired lease is held with that token. The lease row
/// is share-locked like [`lock_fence`], so a release or expiry waits for
/// the caller's transaction.
pub async fn fence_holder(
    conn: &mut PgConnection,
    org: &str,
    resource: &str,
    token: i64,
) -> Result<Option<(String, String)>> {
    let row = sqlx::query(
        "SELECT m.host_kind, m.host_id FROM leases l \
         JOIN machine_instances m ON m.id = l.holder_instance \
         WHERE l.org_id = $1 AND l.resource = $2 AND l.fencing_token = $3 \
         AND l.status = 'held' AND (l.expires_at IS NULL OR l.expires_at > now()) \
         FOR SHARE OF l",
    )
    .bind(org)
    .bind(crate::jsonb::text(resource).as_ref())
    .bind(token)
    .fetch_optional(conn)
    .await?;
    row.map(|row| Ok((row.try_get("host_kind")?, row.try_get("host_id")?)))
        .transpose()
}

/// The exclusive leases held now (unexpired) by machine instances that
/// `session` hosts, as `(resource, fencing token)`, by resource: the fences
/// a swarm sandbox exec of that member session is bound to (§10.3).
pub async fn held_by_session(
    conn: &mut PgConnection,
    org: &str,
    session: &str,
) -> Result<Vec<(String, i64)>> {
    sqlx::query(
        "SELECT l.resource, l.fencing_token FROM leases l \
         JOIN machine_instances m ON m.id = l.holder_instance \
         WHERE l.org_id = $1 AND m.host_kind = 'session' AND m.host_id = $2 \
         AND l.mode = 'exclusive' AND l.status = 'held' \
         AND l.fencing_token IS NOT NULL \
         AND (l.expires_at IS NULL OR l.expires_at > now()) \
         ORDER BY l.resource, l.fencing_token",
    )
    .bind(org)
    .bind(session)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(|row| Ok((row.try_get("resource")?, row.try_get("fencing_token")?)))
    .collect()
}

/// Locks several scopes in one global order, so two releases that touch
/// the same scopes cannot deadlock.
async fn lock_scopes(
    conn: &mut PgConnection,
    mut scopes: Vec<(String, String, String)>,
) -> Result<Vec<(String, String, String)>> {
    scopes.sort();
    scopes.dedup();
    for (org, kind, id) in &scopes {
        lock_scope(conn, org, kind, id).await?;
    }
    Ok(scopes)
}

/// Leases (held and waiting) of an instance.
pub async fn of_instance(conn: &mut PgConnection, instance: &str) -> Result<Vec<LeaseRow>> {
    sqlx::query(concat!(
        "SELECT ",
        lease_columns!(),
        " FROM leases WHERE holder_instance = $1 ORDER BY created_at"
    ))
    .bind(instance)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(lease)
    .collect()
}

/// Leases (held and waiting) in a scope.
pub async fn in_scope(
    conn: &mut PgConnection,
    org: &str,
    kind: &str,
    id: &str,
) -> Result<Vec<LeaseRow>> {
    sqlx::query(concat!(
        "SELECT ",
        lease_columns!(),
        " FROM leases WHERE org_id = $1 AND scope_kind = $2 AND scope_id = $3 ORDER BY created_at"
    ))
    .bind(org)
    .bind(kind)
    .bind(id)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(lease)
    .collect()
}

/// Compare the complete held set, including the row identity for ABA safety.
pub async fn turn_fences(
    conn: &mut PgConnection,
    instance: &str,
) -> Result<Option<serde_json::Value>> {
    // Order scope locks exactly as release does. The caller holds the
    // machine lock. The heartbeat can extend a live token, never revive one.
    let scopes = sqlx::query_as(
        "SELECT DISTINCT org_id,scope_kind,scope_id FROM leases WHERE holder_instance=$1",
    )
    .bind(instance)
    .fetch_all(&mut *conn)
    .await?;
    lock_scopes(conn, scopes).await?;
    let rows: Vec<(String, String, Option<i64>, bool)> = sqlx::query_as(
        "SELECT id,holder_name,fencing_token,
        expires_at IS NULL OR expires_at>clock_timestamp() FROM leases
        WHERE holder_instance=$1 AND status='held' ORDER BY id",
    )
    .bind(instance)
    .fetch_all(conn)
    .await?;
    Ok(rows
        .iter()
        .all(|r| r.2.is_some() && r.3)
        .then(|| serde_json::json!(rows)))
}

/// Notifications and promotions to finish in the sweeping transaction.
pub struct LeaseSweep {
    /// Machine grants that expired.
    pub expired: Vec<LeaseRow>,
    /// Locked scopes to promote once, including released workflow scopes.
    pub scopes: Vec<(String, String, String)>,
}

/// Renews the held leases of live instances (auto-heartbeat) and removes
/// expired leases, but for apps' places ([`crate::lease_groups::fill`]).
/// Lock every scope needing promotion in one global order
/// across machine expiry and workflow release.
pub async fn heartbeat_and_expire(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
) -> Result<LeaseSweep> {
    sqlx::query(
        "UPDATE leases l SET expires_at = $1 + make_interval(secs => l.ttl_secs) \
         FROM machine_instances mi WHERE mi.id = l.holder_instance AND mi.status = 'active' \
         AND l.status = 'held' AND l.ttl_secs IS NOT NULL AND l.expires_at > $1",
    )
    .bind(now)
    .execute(&mut *conn)
    .await?;
    let mut scopes: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT DISTINCT org_id, scope_kind, scope_id FROM leases WHERE status = 'held' \
         AND holder_key IS NULL AND expires_at IS NOT NULL AND expires_at <= $1",
    )
    .bind(now)
    .fetch_all(&mut *conn)
    .await?;
    scopes.extend(workflow_releases(conn).await?);
    let scopes = lock_scopes(conn, scopes).await?;
    let expired=sqlx::query(concat!(
        "DELETE FROM leases WHERE status = 'held' AND holder_key IS NULL AND expires_at IS NOT NULL AND expires_at <= $1 RETURNING ",
        lease_columns!()
    ))
    .bind(now)
    .fetch_all(conn)
    .await?
    .into_iter()
    .map(lease)
    .collect::<Result<_>>()?;
    Ok(LeaseSweep { expired, scopes })
}

/// Every waiting lease with the holders it waits behind: edges of the
/// wait-for graph `(waiting instance, holding instance, resource)`. The
/// conflict is the kernel's: SQL `LIKE` would read `_`, `%` and `\` in a
/// resource as patterns and report a waiter behind an unrelated holder.
///
/// Lease-group capacity waiters (`scope_kind = 'group'`) are excluded: they
/// belong to turns or app places (`holder_machine_id IS NULL`), never machine
/// instances, and hold at most one capacity slot per turn/key (blocked turns
/// release their counted slot, and group handovers leave the old group first),
/// so they cannot participate in a machine wait-for deadlock cycle.
pub async fn wait_edges(
    conn: &mut PgConnection,
    org: Option<&str>,
) -> Result<Vec<(String, String, String)>> {
    let pairs: Vec<(String, String, String, String)> = sqlx::query_as(
        "SELECT w.holder_instance, h.holder_instance, w.resource, h.resource FROM leases w \
         JOIN leases h ON h.org_id = w.org_id AND h.scope_kind = w.scope_kind \
         AND h.scope_id = w.scope_id AND h.status = 'held' \
         WHERE w.status = 'waiting' AND w.scope_kind <> 'group' \
         AND w.holder_instance <> h.holder_instance \
         AND ($1::text IS NULL OR w.org_id = $1)",
    )
    .bind(org)
    .fetch_all(conn)
    .await?;
    let mut edges: Vec<(String, String, String)> = pairs
        .into_iter()
        .filter(|(_, _, want, held)| conflicts(want, held))
        .map(|(waiter, holder, want, _)| (waiter, holder, want))
        .collect();
    edges.sort();
    edges.dedup();
    Ok(edges)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn held(resource: &str, mode: &str) -> LeaseRow {
        LeaseRow {
            id: resource.to_owned(),
            org_id: "o".into(),
            scope_kind: "swarm".into(),
            scope_id: "s".into(),
            resource: resource.into(),
            mode: mode.into(),
            capacity: Some(2),
            holder_instance: "i".into(),
            holder_name: "n".into(),
            release_on: "run".into(),
            status: "held".into(),
            fencing_token: Some(1),
            ttl_secs: None,
            expires_at: None,
            created_at: Utc::now(),
            granted_at: None,
        }
    }

    #[test]
    fn prefixes_conflict_on_segment_boundaries_only() {
        assert!(conflicts("repo/main", "repo/main"));
        assert!(conflicts("repo", "repo/main"));
        assert!(conflicts("repo/main/x", "repo/main"));
        assert!(!conflicts("repo/main", "repo/mainline"));
        assert!(!conflicts("a", "b"));
    }

    #[test]
    fn modes_share_or_exclude_as_declared() {
        let shared = [held("db", "shared")];
        assert!(grantable("shared", "db", None, &shared));
        assert!(!grantable("exclusive", "db", None, &shared));
        assert!(!grantable(
            "shared",
            "db",
            None,
            &[held("db/x", "exclusive")]
        ));
        assert!(grantable("exclusive", "other", None, &shared));
        let one = [held("pool", "capacity")];
        assert!(grantable("capacity", "pool", Some(2), &one));
        let two = [held("pool", "capacity"), held("pool", "capacity")];
        assert!(!grantable("capacity", "pool", Some(2), &two));
        assert!(!grantable("capacity", "pool/a", Some(2), &one));
    }

    #[test]
    fn a_larger_capacity_request_cannot_widen_a_smaller_pool() {
        let mut one = held("pool", "capacity");
        one.capacity = Some(1);
        // Held with capacity 1: a caller asking for 5 slots still waits.
        assert!(!grantable(
            "capacity",
            "pool",
            Some(5),
            std::slice::from_ref(&one)
        ));
        // An empty pool takes the request's own size.
        assert!(grantable("capacity", "pool", Some(5), &[]));
        // The request's smaller cap binds too.
        let mut big = held("pool", "capacity");
        big.capacity = Some(5);
        assert!(!grantable(
            "capacity",
            "pool",
            Some(1),
            std::slice::from_ref(&big)
        ));
        assert!(grantable(
            "capacity",
            "pool",
            Some(3),
            std::slice::from_ref(&big)
        ));
    }
}
