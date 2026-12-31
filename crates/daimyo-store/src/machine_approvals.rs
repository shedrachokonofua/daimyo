//! Machine approvals (INV-APPROVAL-1): the rows a machine's
//! `requestApproval` opens in the shared `approvals` table (`kind =
//! 'machine'`), and the one place their end is announced — the
//! `daimyo.approval.v1` CloudEvent, the terminal audit record and the
//! `approvalResolved` item in the machine's inbox.
//!
//! Lock order, everywhere: the machine instance, then the approval row,
//! except the resolve path, which already holds the approval row (`FOR
//! UPDATE`, no write yet) and then takes the instance before it writes.
//! Every path that holds the instance first takes approval rows `SKIP
//! LOCKED`, and an approval row write only ever happens under the instance
//! lock, so no two of them wait on each other.

use chrono::{DateTime, Utc};
use daimyo_kernel::approval;
use daimyo_types::events::{APPROVAL_V1, CloudEvent, approval_resource, source, subject_token};
use daimyo_types::ids::{OrgName, ProjectName, SwarmId};
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;

use crate::approvals::{ApprovalRow, decode_dynamic_approval};
use crate::audit::{self, AuditRecord, Decision};
use crate::error::{Result, StoreError};
use crate::machines::{self, NewItem};

macro_rules! columns {
    () => {
        "id, org_id, project, kind, workflow_run_id, step_path, title, description, assignees, \
         form, decisions, state, decision, values, resolved_by, note, scope, task_id, session_id, \
         server, tool, arguments, job_id, job_generation, expires_at, created_at, updated_at, \
         resolved_at"
    };
}

/// A machine approval to open.
#[derive(Clone, Debug, PartialEq)]
pub struct NewMachineApproval {
    /// Approval id (used only when a new row is opened).
    pub id: String,
    /// The machine's org.
    pub org: String,
    /// The machine's project.
    pub project: String,
    /// The machine instance that hears its end.
    pub instance_id: String,
    /// Correlation key.
    pub key: String,
    /// The outboxed effect that opens it: `<instance>:<journal seq>:<ordinal>`.
    pub effect: String,
    /// Title.
    pub title: String,
    /// Longer message.
    pub description: Option<String>,
    /// Users and groups that may resolve it.
    pub assignees: Vec<String>,
    /// JSON Schema of the resolution's values.
    pub form: Value,
    /// Allowed decisions.
    pub decisions: Vec<String>,
    /// When it expires unresolved.
    pub expires_at: Option<DateTime<Utc>>,
    /// The swarm the machine belongs to, for the swarm's approval listing,
    /// quiescence and close.
    pub swarm_id: Option<String>,
}

/// What [`open`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened {
    /// The approval the request names.
    pub id: String,
    /// Whether this call opened it (false: a replayed effect, or a key that
    /// was already open).
    pub created: bool,
}

/// Opens a machine approval, idempotently. The caller holds the
/// instance's lock. A replay of the same effect returns the approval it
/// opened; a key that is open keeps that approval (`approval::request`).
pub async fn open(conn: &mut PgConnection, new: &NewMachineApproval) -> Result<Opened> {
    let key_open = existing(conn, new).await?;
    if approval::request(key_open.is_some()) == approval::Request::Keep {
        return Ok(Opened {
            id: key_open.unwrap_or_default(),
            created: false,
        });
    }
    let inserted: Option<String> = sqlx::query_scalar(
        "INSERT INTO approvals (id, org_id, project, kind, title, description, assignees, form, \
         decisions, state, expires_at, machine_instance_id, machine_key, machine_effect, swarm_id) \
         VALUES ($1, $2, $3, 'machine', $4, $5, $6, $7, $8, 'open', $9, $10, $11, $12, $13) \
         ON CONFLICT DO NOTHING RETURNING id",
    )
    .bind(&new.id)
    .bind(&new.org)
    .bind(&new.project)
    .bind(crate::jsonb::text(&new.title).as_ref())
    .bind(crate::jsonb::text_opt(new.description.as_deref()).as_deref())
    .bind(crate::jsonb::texts(&new.assignees).as_ref())
    .bind(crate::jsonb::value(&new.form)?.as_ref())
    .bind(crate::jsonb::texts(&new.decisions).as_ref())
    .bind(new.expires_at)
    .bind(&new.instance_id)
    .bind(crate::jsonb::text(&new.key).as_ref())
    .bind(&new.effect)
    .bind(&new.swarm_id)
    .fetch_optional(&mut *conn)
    .await?;
    match inserted {
        Some(id) => Ok(Opened { id, created: true }),
        None => Ok(Opened {
            id: existing(conn, new)
                .await?
                .ok_or_else(|| StoreError::NotFound {
                    entity: "machine approval",
                    id: new.key.clone(),
                })?,
            created: false,
        }),
    }
}

/// The approval a replay of `new`'s effect opened, else the open approval
/// with `new`'s key.
async fn existing(conn: &mut PgConnection, new: &NewMachineApproval) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT id FROM approvals WHERE kind = 'machine' AND machine_instance_id = $1 \
         AND (machine_effect = $2 OR (machine_key = $3 AND state = 'open')) \
         ORDER BY (machine_effect IS NOT DISTINCT FROM $2) DESC LIMIT 1",
    )
    .bind(&new.instance_id)
    .bind(&new.effect)
    .bind(crate::jsonb::text(&new.key).as_ref())
    .fetch_optional(conn)
    .await?)
}

/// Could an earlier outbox effect still open this request?
pub async fn request_pending(
    conn: &mut PgConnection,
    effect: &machines::EffectRow,
    key: &str,
) -> Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM machine_effects
         WHERE instance_id = $1 AND (journal_seq, ordinal) < ($2, $3)
           AND status = 'pending' AND effect->>'effect' = 'requestApproval' AND effect->>'key' = $4)",
    )
    .bind(&effect.instance_id)
    .bind(effect.journal_seq)
    .bind(effect.ordinal)
    .bind(key)
    .fetch_one(conn)
    .await?)
}

/// Open request for this instance and key, with the outbox position that
/// created it. The caller holds the instance lock and must still use
/// [`claim`] before writing, so an owner holding the row lock can finish.
pub async fn open_request(
    conn: &mut PgConnection,
    instance: &str,
    key: &str,
) -> Result<Option<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT id, machine_effect FROM approvals \
         WHERE kind = 'machine' AND state = 'open' AND machine_instance_id = $1 AND machine_key = $2",
    )
    .bind(instance)
    .bind(key)
    .fetch_optional(conn)
    .await?)
}

/// The machine an approval reports to: `(instance id, correlation key)`,
/// or `None` for another kind.
pub async fn link(conn: &mut PgConnection, id: &str) -> Result<Option<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT machine_instance_id, machine_key FROM approvals \
         WHERE id = $1 AND kind = 'machine'",
    )
    .bind(id)
    .fetch_optional(conn)
    .await?)
}

/// The machine host that owns one swarm approval.
#[derive(Clone, Debug, PartialEq, Eq, sqlx::FromRow)]
pub struct HostLink {
    /// The approval this link belongs to.
    pub approval_id: String,
    /// The approval's correlation key.
    pub key: String,
    /// The durable machine instance.
    pub instance_id: String,
    /// `session` or `swarm`.
    pub host_kind: String,
    /// The hosting session or swarm.
    pub host_id: String,
    /// The hosting session's agent; `None` for a swarm host.
    pub agent: Option<String>,
    /// The hosting session's turn operation; `None` for a swarm host.
    pub turn_operation: Option<String>,
    /// The hosting session's owner; `None` for a swarm host.
    pub owner: Option<String>,
}

/// The host links of `approval_ids`, in one query. A row is returned only
/// when the approval, its machine instance and the host all belong to
/// `org`, `project` and `swarm`; any other link is absent from the result.
///
/// The engine role bypasses row security, so every scope is a predicate here.
pub async fn host_links(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    swarm: &SwarmId,
    approval_ids: &[String],
) -> Result<Vec<HostLink>> {
    Ok(sqlx::query_as(
        "SELECT a.id AS approval_id, a.machine_key AS key, mi.id AS instance_id, \
                mi.host_kind, mi.host_id, s.agent, s.turn_operation, s.owner \
         FROM approvals a \
         JOIN machine_instances mi ON mi.id = a.machine_instance_id \
              AND mi.org_id = a.org_id AND mi.project = a.project \
         LEFT JOIN sessions s ON mi.host_kind = 'session' AND s.id = mi.host_id \
              AND s.org_id = a.org_id AND s.project = a.project AND s.swarm_id = a.swarm_id \
         WHERE a.id = ANY($4) AND a.kind = 'machine' \
           AND a.org_id = $1 AND a.project = $2 AND a.swarm_id = $3 \
           AND a.machine_key <> '' AND mi.id <> '' AND mi.host_id <> '' \
           AND ((mi.host_kind = 'swarm' AND mi.host_id = a.swarm_id) \
                OR (mi.host_kind = 'session' AND s.id IS NOT NULL))",
    )
    .bind(org.as_str())
    .bind(project.as_str())
    .bind(swarm.as_str())
    .bind(approval_ids)
    .fetch_all(conn)
    .await?)
}

/// Cancels an instance's open approvals whose rows nobody else holds (`SKIP
/// LOCKED`: a resolution in flight finishes instead). The caller holds the
/// instance's lock and announces each with [`announce`].
pub async fn cancel_open(conn: &mut PgConnection, instance_id: &str) -> Result<Vec<ApprovalRow>> {
    let rows = sqlx::query(concat!(
        "WITH canceled AS ( \
             UPDATE approvals SET state = 'canceled', resolved_at = now(), updated_at = now() \
             WHERE id IN (SELECT id FROM approvals WHERE kind = 'machine' \
                          AND machine_instance_id = $1 AND state = 'open' \
                          FOR UPDATE SKIP LOCKED) \
             RETURNING id) \
         SELECT ",
        columns!(),
        " FROM approvals WHERE id IN (SELECT id FROM canceled) ORDER BY id"
    ))
    .bind(instance_id)
    .fetch_all(conn)
    .await?;
    rows.iter().map(decode_dynamic_approval).collect()
}

/// Open machine approvals the sweep should end: `(approval, instance)`
/// pairs past their deadline at `now`, or whose machine is no longer
/// active (or gone). Read without locks; [`claim`] re-checks each.
pub async fn sweep_candidates(
    conn: &mut PgConnection,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<(String, String)>> {
    Ok(sqlx::query_as(
        "SELECT a.id, a.machine_instance_id FROM approvals a \
         LEFT JOIN machine_instances mi ON mi.id = a.machine_instance_id \
         WHERE a.kind = 'machine' AND a.state = 'open' \
           AND ((a.expires_at IS NOT NULL AND a.expires_at <= $1) \
                OR mi.id IS NULL OR mi.status NOT IN ('active','faulted')) \
         ORDER BY a.id LIMIT $2",
    )
    .bind(now)
    .bind(limit)
    .fetch_all(conn)
    .await?)
}

/// Locks one open machine approval without waiting; `None` when it is no
/// longer open or someone else holds it.
pub async fn claim(conn: &mut PgConnection, id: &str) -> Result<Option<ApprovalRow>> {
    let row = sqlx::query(concat!(
        "SELECT ",
        columns!(),
        " FROM approvals WHERE id = $1 AND kind = 'machine' AND state = 'open' \
         FOR UPDATE SKIP LOCKED"
    ))
    .bind(id)
    .fetch_optional(conn)
    .await?;
    row.as_ref().map(decode_dynamic_approval).transpose()
}

/// Who ended an approval, as the machine hears it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Ender {
    /// `user`, `service`, `member` (a resolver) or `engine` (expiry,
    /// cancellation).
    pub author_kind: String,
    /// The resolver's `sub`, when a principal resolved it.
    pub sub: Option<String>,
}

impl Ender {
    /// Daimyo itself: an expiry or a cancellation.
    pub fn engine() -> Self {
        Self {
            author_kind: "engine".to_owned(),
            sub: None,
        }
    }
}

/// Announces an approval's move out of `open` to `state` (already
/// written by the caller, who won it): the `daimyo.approval.v1` event, and
/// for an expiry or a cancellation the terminal audit record (a resolution
/// is audited by its `approval::resolve` decision). Then the machine hears
/// it once, as `approvalResolved` named by its key, when it is still
/// active (`approval::delivers`); its lock is taken here. Returns whether
/// it was delivered.
pub async fn announce(
    conn: &mut PgConnection,
    id: &str,
    state: approval::State,
    ender: &Ender,
    cause: &str,
) -> Result<bool> {
    let row = crate::approvals::get(conn, id)
        .await?
        .ok_or_else(|| StoreError::NotFound {
            entity: "approval",
            id: id.to_owned(),
        })?;
    let Some((instance_id, key)) = link(conn, id).await? else {
        return Ok(false);
    };
    let org: OrgName = row.org_id.parse().map_err(invalid)?;
    let project: ProjectName = row.project.parse().map_err(invalid)?;
    if state != approval::State::Resolved {
        audit::append_in(
            conn,
            &AuditRecord {
                org: org.clone(),
                principal: ender.sub.clone().unwrap_or_else(|| "daimyo:engine".into()),
                act: None,
                action: if state == approval::State::Expired {
                    "approval::expire".into()
                } else {
                    "approval::cancel".into()
                },
                resource: format!("orgs/{org}/projects/{project}/approvals/{id}"),
                decision: Decision::NotApplicable,
                policy_ids: Vec::new(),
                request_id: None,
                detail: json!({"approvalId": id, "cause": cause, "machineInstanceId": instance_id,
                               "key": key, "expiresAt": row.expires_at}),
            },
        )
        .await?;
    }
    emit(conn, &row, &instance_id, &key, state).await?;
    let active = match machines::lock(conn, &instance_id).await? {
        Some(instance) => approval::keeps_open(&instance.status),
        None => false,
    };
    if !approval::delivers(true, active) {
        return Ok(false);
    }
    machines::deliver(
        conn,
        &instance_id,
        &row.org_id,
        &NewItem {
            id: ulid::Ulid::generate().to_string(),
            kind: "approvalResolved".to_owned(),
            name: Some(key.clone()),
            payload: json!({
                "approvalId": id, "key": key, "state": state.as_str(),
                "decision": row.decision, "values": row.values,
                "resolvedBy": row.resolved_by, "title": row.title,
                "at": row.resolved_at,
            }),
            author_kind: ender.author_kind.clone(),
            trust: "private".to_owned(),
            sender: ender.sub.clone(),
            hop: 0,
            dedupe_key: Some(format!("approval:{id}")),
        },
    )
    .await?;
    Ok(true)
}

/// Publishes a machine approval's `daimyo.approval.v1` event for `state`
/// (`open` when it is opened) through the outbox.
pub async fn emit(
    conn: &mut PgConnection,
    row: &ApprovalRow,
    instance_id: &str,
    key: &str,
    state: approval::State,
) -> Result<()> {
    let org: OrgName = row.org_id.parse().map_err(invalid)?;
    let project: ProjectName = row.project.parse().map_err(invalid)?;
    let sequence = crate::approvals::next_sequence(conn, &row.id).await?;
    let event = CloudEvent::new(
        source(&org, &project),
        approval_resource(&row.id),
        APPROVAL_V1,
        sequence,
        json!({"id": row.id, "kind": "machine", "machineInstanceId": instance_id, "key": key,
               "state": state.as_str(), "decision": row.decision}),
    );
    let subject = format!(
        "daimyo.{}.approvals.{}",
        subject_token(org.as_str()),
        subject_token(&row.id)
    );
    let event = serde_json::to_value(event).map_err(invalid)?;
    crate::outbox::insert(conn, org.as_str(), &subject, &event).await?;
    Ok(())
}

fn invalid(err: impl std::fmt::Display) -> StoreError {
    StoreError::InvalidValue {
        entity: "approval",
        value: err.to_string(),
    }
}
