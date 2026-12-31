//! Database-side authorization with `pg_cedar` (#21), used only when the
//! extension is installed (the PG-19 aether image). PG17 and plain
//! PostgreSQL keep the application-level Cedar decision alone; with the
//! extension the database decides the same call again, so a bug in the
//! engine cannot widen access.
//!
//! The broker flow (pg_cedar C1) for one protected transaction:
//!
//! 1. `SELECT cedar.challenge()` in the store transaction (READ COMMITTED,
//!    top level: never in a savepoint);
//! 2. mint a compact ES256 JWS (`typ: aether-pg+jwt`, pinned `kid`, one
//!    database audience, at most 60 s, RFC 8725) that binds the challenge,
//!    the subject and the attachment's grant;
//! 3. `SELECT cedar.bind($1)` as its own parameterized statement;
//! 4. `SELECT cedar.require(action, org, store)`, which raises 42501.
//!
//! Identity: each caller is registered once as a pg_cedar principal
//! (`cedar.register_principal`, keyed by the assertion's opaque `sub`), and
//! each grant is a root grant to that principal (`cedar.issue`).
//!
//! Policies: the database decides data-plane actions only (pg_cedar's
//! canonical `Data::*` schema), so the bundle is daimyo's fixed data-plane
//! policy ([`DATA_POLICIES`]): every `state::*` action the verified grant
//! carries, under pg_cedar's unoverridable baseline. The engine's own
//! control-plane policies stay in the engine. The bundle is a signed
//! `PolicyBundleArtifact`, staged with `cedar.stage` and activated per org
//! with `cedar.activate` whenever its digest changes.
//!
//! Operator setup (once per database): `cedar.register_instance(<audience>,
//! ARRAY['<broker role>'])` and `cedar.register_issuer(<iss>, <kid>,
//! 'ES256', <public key>, <valid until>, true)`: the issuer key also
//! publishes the bundle.

#![allow(clippy::result_large_err)]

use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use base64::Engine;
use chrono::Utc;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use jsonwebtoken::{Algorithm, EncodingKey, Header};
use p256::ecdsa::signature::Signer;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::PgConnection;

/// The assertion type pg_cedar accepts.
pub const ASSERTION_TYPE: &str = "aether-pg+jwt";
/// Assertion lifetime (pg_cedar caps it at 60 s).
pub const ASSERTION_TTL_SECS: i64 = 30;

/// Which aether extensions the database has.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Extensions {
    /// pg_cedar: database-side authorization.
    pub cedar: bool,
    /// pg_lattice: typed projection views.
    pub lattice: bool,
    /// pg_loro: CRDT documents.
    pub loro: bool,
}

static DETECTED: Mutex<Option<(Instant, Extensions)>> = Mutex::new(None);
const DETECT_TTL: Duration = Duration::from_secs(60);

/// Detects the installed extensions (cached for a minute: an extension
/// created later is picked up without a restart).
pub async fn detect(conn: &mut PgConnection) -> Extensions {
    if let Some((at, ext)) = *DETECTED.lock().expect("detect lock")
        && at.elapsed() < DETECT_TTL
    {
        return ext;
    }
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT extname::text FROM pg_extension WHERE extname IN ('pg_cedar', 'pg_lattice', 'pg_loro')",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap_or_default();
    let ext = Extensions {
        cedar: names.iter().any(|n| n == "pg_cedar"),
        lattice: names.iter().any(|n| n == "pg_lattice"),
        loro: names.iter().any(|n| n == "pg_loro"),
    };
    *DETECTED.lock().expect("detect lock") = Some((Instant::now(), ext));
    ext
}

/// The pinned issuer profile: who signs assertions and policy bundles.
pub struct Issuer {
    key: EncodingKey,
    signer: p256::ecdsa::SigningKey,
    /// Pinned key id.
    pub kid: String,
    /// `iss`.
    pub iss: String,
    /// The one database audience.
    pub audience: String,
    /// The broker role the deployment expects to connect as; empty when
    /// unpinned. The `broker` claim is always the live `session_user`
    /// (pg_cedar compares the two); a pin that disagrees fails closed.
    pub broker: String,
}

impl Issuer {
    /// An issuer from a PKCS#8 P-256 PEM key.
    pub fn from_pem(
        pem: &str,
        kid: &str,
        iss: &str,
        audience: &str,
        broker: &str,
    ) -> Result<Self, String> {
        use p256::pkcs8::DecodePrivateKey;
        let signer = p256::ecdsa::SigningKey::from_pkcs8_pem(pem).map_err(|e| e.to_string())?;
        let key = EncodingKey::from_ec_pem(pem.as_bytes()).map_err(|e| e.to_string())?;
        Ok(Self {
            key,
            signer,
            kid: kid.to_owned(),
            iss: iss.to_owned(),
            audience: audience.to_owned(),
            broker: broker.to_owned(),
        })
    }

    /// The deployment's issuer, from `DAIMYO_PG_CEDAR_KEY_FILE`,
    /// `DAIMYO_PG_CEDAR_KID`, `DAIMYO_PG_CEDAR_ISSUER`,
    /// `DAIMYO_PG_CEDAR_AUDIENCE` and `DAIMYO_PG_CEDAR_BROKER`. `None` when
    /// unconfigured: then the database cannot verify our assertions and the
    /// extension path stays off.
    pub fn from_env() -> Option<&'static Issuer> {
        static ISSUER: OnceLock<Option<Issuer>> = OnceLock::new();
        ISSUER
            .get_or_init(|| {
                let path = std::env::var("DAIMYO_PG_CEDAR_KEY_FILE").ok()?;
                let pem = std::fs::read_to_string(path).ok()?;
                let var = |k: &str, d: &str| std::env::var(k).unwrap_or_else(|_| d.to_owned());
                Issuer::from_pem(
                    &pem,
                    &var("DAIMYO_PG_CEDAR_KID", "daimyo-1"),
                    &var("DAIMYO_PG_CEDAR_ISSUER", "daimyo"),
                    &var("DAIMYO_PG_CEDAR_AUDIENCE", "daimyo-db"),
                    &var("DAIMYO_PG_CEDAR_BROKER", ""),
                )
                .map_err(|err| tracing::warn!(error = %err, "pg_cedar issuer key unusable"))
                .ok()
            })
            .as_ref()
    }

    /// Mints one assertion.
    pub fn mint(&self, claims: &Claims) -> Result<String, String> {
        let mut header = Header::new(Algorithm::ES256);
        header.typ = Some(ASSERTION_TYPE.to_owned());
        header.kid = Some(self.kid.clone());
        let token = jsonwebtoken::encode(&header, claims, &self.key).map_err(|e| e.to_string())?;
        if token.len() > 16 * 1024 {
            return Err("assertion over 16 KiB".to_owned());
        }
        Ok(token)
    }

    /// A detached ES256 signature over a policy bundle, raw `r || s`
    /// (64 bytes), as `cedar.stage` verifies it.
    pub fn sign(&self, bytes: &[u8]) -> Vec<u8> {
        let sig: p256::ecdsa::Signature = self.signer.sign(bytes);
        sig.to_bytes().to_vec()
    }
}

/// The assertion claims (pg_cedar C1). Task assertions carry the task
/// fields; others omit them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Claims {
    /// Issuer.
    pub iss: String,
    /// Opaque principal UID.
    pub sub: String,
    /// The one database audience.
    pub aud: String,
    /// Issued at.
    pub iat: i64,
    /// Not before.
    pub nbf: i64,
    /// Expiry (≤ 60 s after `iat`).
    pub exp: i64,
    /// Unique id.
    pub jti: String,
    /// Org.
    pub org: String,
    /// `user`, `service` or `task`.
    pub actor_kind: String,
    /// The broker role.
    pub broker: String,
    /// The transaction challenge, base64url.
    pub challenge: String,
    /// The grant backing the call.
    pub grant_id: String,
    /// Its revision.
    pub grant_revision: i64,
    /// The store's authority epoch.
    pub subject_epoch: i64,
    /// Task id (tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Agent revision (tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_revision: Option<String>,
    /// `task` or `session` (tasks).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workload_kind: Option<String>,
}

/// A stable opaque UUID for a subject or grant key (pg_cedar never sees a
/// raw principal string).
pub fn opaque_uuid(input: &str) -> String {
    let mut h: [u8; 16] = Sha256::digest(input.as_bytes())[..16]
        .try_into()
        .expect("16 bytes");
    h[6] = (h[6] & 0x0f) | 0x50;
    h[8] = (h[8] & 0x3f) | 0x80;
    let hex = hex::encode(h);
    format!(
        "{}-{}-{}-{}-{}",
        &hex[..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..]
    )
}

/// The grant one call runs under.
#[derive(Clone, Debug, PartialEq)]
pub struct Grant {
    /// Grant id.
    pub id: String,
    /// Revision.
    pub revision: i64,
    /// The store's authority epoch the grant was issued at.
    pub epoch: i64,
    /// The recipient principal's pg_cedar `subject_epoch`.
    pub subject_epoch: i64,
}

/// The pg_cedar actor kind of `principal`.
pub fn actor_kind(principal: &Principal) -> &'static str {
    match principal {
        Principal::Workload { .. } => "task",
        Principal::User { .. } => "user",
        _ => "service",
    }
}

/// The claims for `principal` under `grant`, bound to `challenge`.
pub fn claims_for(
    issuer: &Issuer,
    principal: &Principal,
    broker: &str,
    challenge: &[u8],
    grant: &Grant,
) -> Claims {
    let now = Utc::now().timestamp();
    let (actor_kind, task_id, agent_revision, workload_kind) = match principal {
        Principal::Workload {
            revision, workload, ..
        } => {
            let (kind, id) = crate::memory::workload_key(workload);
            (
                "task",
                principal
                    .task_id()
                    .map(|t| t.to_string())
                    .or_else(|| Some(id.to_owned())),
                Some(revision.to_string()),
                Some(kind.to_owned()),
            )
        }
        Principal::User { .. } => ("user", None, None, None),
        _ => ("service", None, None, None),
    };
    Claims {
        iss: issuer.iss.clone(),
        sub: opaque_uuid(&format!("{}:{}", principal.org(), principal.sub())),
        aud: issuer.audience.clone(),
        iat: now,
        nbf: now,
        exp: now + ASSERTION_TTL_SECS,
        jti: ulid::Ulid::generate().to_string(),
        org: principal.org().to_string(),
        actor_kind: actor_kind.to_owned(),
        broker: broker.to_owned(),
        challenge: base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(challenge),
        grant_id: grant.id.clone(),
        grant_revision: grant.revision,
        subject_epoch: grant.subject_epoch,
        task_id,
        agent_revision,
        workload_kind,
    }
}

/// Logs a refused database authorization step, then answers as an
/// invisible store does (no detail reaches the caller).
fn logged(step: &str, err: sqlx::Error) -> Problem {
    tracing::warn!(step, error = %err, "pg_cedar refused");
    denied()
}

fn denied() -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail("the data store is unavailable")
}

/// Binds `principal` to the transaction and asks the database to decide
/// `action` on `store` again. Call at the top of a store transaction, at
/// most once, never inside a savepoint.
pub async fn bind_and_require(
    conn: &mut PgConnection,
    issuer: &Issuer,
    principal: &Principal,
    grant: &Grant,
    action: &str,
    org: &str,
    store: &str,
) -> Result<(), Problem> {
    let (challenge, broker): (Vec<u8>, String) =
        sqlx::query_as("SELECT cedar.challenge(), session_user::text")
            .fetch_one(&mut *conn)
            .await
            .map_err(|err| logged("challenge", err))?;
    if !issuer.broker.is_empty() && issuer.broker != broker {
        tracing::error!(
            expected = %issuer.broker,
            actual = %broker,
            "pg_cedar: the engine connects as a role other than DAIMYO_PG_CEDAR_BROKER; refusing"
        );
        return Err(denied());
    }
    let token = issuer
        .mint(&claims_for(issuer, principal, &broker, &challenge, grant))
        .map_err(|err| {
            tracing::warn!(error = %err, "pg_cedar assertion");
            denied()
        })?;
    // A separate parameterized statement: the token is never interpolated.
    sqlx::query("SELECT cedar.bind($1)")
        .bind(&token)
        .execute(&mut *conn)
        .await
        .map_err(|err| logged("bind", err))?;
    require(conn, action, org, store).await
}

/// `cedar.require` under the transaction's bound assertion.
async fn require(
    conn: &mut PgConnection,
    action: &str,
    org: &str,
    store: &str,
) -> Result<(), Problem> {
    sqlx::query("SELECT cedar.require($1, $2, $3)")
        .bind(action)
        .bind(org)
        .bind(store)
        .execute(&mut *conn)
        .await
        .map_err(|err| match err.as_database_error().and_then(|d| d.code()) {
            Some(code) if code == "42501" => {
                tracing::info!(action, store, "pg_cedar denied");
                Problem::new(ProblemKind::PolicyDenied)
                    .with_detail(format!("{action} is not permitted"))
            }
            _ => logged("require", err),
        })?;
    Ok(())
}

/// The closed pg_cedar grant scope for `actions` on `stores`.
pub fn grant_scope(
    org: &str,
    stores: &[&str],
    actions: &[&str],
    can_delegate: bool,
) -> serde_json::Value {
    serde_json::json!({
        "org": org, "stores": stores, "actions": actions, "purpose": GRANT_PURPOSE,
        "allowed_recipient_kinds": ["task", "user", "service"], "can_delegate": can_delegate,
    })
}

/// The one purpose daimyo's grants carry (pg_cedar requires one).
pub const GRANT_PURPOSE: &str = "daimyo-data-store";

/// Issues a root pg_cedar grant to the registered principal `principal_id`
/// and returns `(grant id, revision)`.
pub async fn issue_grant(
    conn: &mut PgConnection,
    org: &str,
    principal_id: &str,
    stores: &[&str],
    actions: &[&str],
    ttl: chrono::TimeDelta,
) -> Result<(String, i64), Problem> {
    let id: String = sqlx::query_scalar(
        "SELECT cedar.issue(NULL, $1::uuid, $2, now() + make_interval(secs => $3::double precision), NULL, NULL)::text",
    )
    .bind(principal_id)
    .bind(grant_scope(org, stores, actions, false))
    .bind(ttl.num_seconds() as f64)
    .fetch_one(conn)
    .await
    .map_err(|err| {
        tracing::warn!(error = %err, "pg_cedar issue");
        Problem::new(ProblemKind::Unavailable).with_detail("the database refused the grant")
    })?;
    Ok((id, 1))
}

/// How long an issued grant lives (`cedar.issue` expiry).
pub const GRANT_TTL_DAYS: i64 = 30;
/// A grant this close to expiry is reissued rather than reused.
pub const GRANT_REFRESH_DAYS: i64 = 1;

/// Whether a held grant may serve a call: the same access exactly (a write
/// grant never serves a read: authority only narrows by reissue, never by
/// reuse), issued at the store's current authority epoch, and not about to
/// lapse.
pub fn reusable(
    held_access: &str,
    held_epoch: i64,
    expires_at: chrono::DateTime<Utc>,
    access: &str,
    epoch: i64,
    now: chrono::DateTime<Utc>,
) -> bool {
    daimyo_kernel::grant::reusable(
        held_access,
        held_epoch,
        expires_at.timestamp(),
        access,
        epoch,
        now.timestamp(),
        chrono::TimeDelta::days(GRANT_REFRESH_DAYS).num_seconds(),
    )
}

/// The pg_cedar principal behind `recipient` (`<org>:<sub>`): registered
/// on first use under the assertion's opaque subject, and remembered with
/// its `subject_epoch` in `cedar_principals` (the same database, so the two
/// never drift). Returns `(principal id, subject epoch)`.
pub async fn ensure_principal(
    conn: &mut PgConnection,
    issuer: &Issuer,
    org: &str,
    recipient: &str,
    actor_kind: &str,
) -> Result<(String, i64), Problem> {
    let held: Option<(String, String, i64)> = sqlx::query_as(
        "SELECT principal_id::text, actor_kind, subject_epoch FROM cedar_principals \
         WHERE org_id = $1 AND recipient = $2 FOR UPDATE",
    )
    .bind(org)
    .bind(recipient)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|err| logged("read principal", err))?;
    if let Some((id, kind, epoch)) = &held
        && kind == actor_kind
    {
        return Ok((id.clone(), *epoch));
    }
    // Registering again bumps the principal's subject_epoch, which retires
    // assertions minted for its earlier record.
    let id: String = sqlx::query_scalar("SELECT cedar.register_principal($1, $2, $3, $4)::text")
        .bind(&issuer.iss)
        .bind(opaque_uuid(recipient))
        .bind(org)
        .bind(actor_kind)
        .fetch_one(&mut *conn)
        .await
        .map_err(|err| logged("register principal", err))?;
    let epoch = held.map_or(1, |(_, _, epoch)| epoch + 1);
    sqlx::query(
        "INSERT INTO cedar_principals (org_id, recipient, actor_kind, principal_id, subject_epoch) \
         VALUES ($1, $2, $3, $4::uuid, $5) ON CONFLICT (org_id, recipient) DO UPDATE SET \
         actor_kind = EXCLUDED.actor_kind, principal_id = EXCLUDED.principal_id, \
         subject_epoch = EXCLUDED.subject_epoch",
    )
    .bind(org)
    .bind(recipient)
    .bind(actor_kind)
    .bind(&id)
    .bind(epoch)
    .execute(&mut *conn)
    .await
    .map_err(|err| logged("record principal", err))?;
    Ok((id, epoch))
}

/// The grant `recipient` holds on `store` for exactly `access`, issued on
/// first use and reissued when the access, the authority epoch or the
/// expiry no longer fit.
#[allow(clippy::too_many_arguments)]
pub async fn ensure_grant(
    conn: &mut PgConnection,
    issuer: &Issuer,
    org: &str,
    store: &str,
    recipient: &str,
    actor_kind: &str,
    access: &str,
    epoch: i64,
) -> Result<Grant, Problem> {
    let (principal_id, subject_epoch) =
        ensure_principal(conn, issuer, org, recipient, actor_kind).await?;
    let held: Option<(String, i64, String, i64, chrono::DateTime<Utc>)> = sqlx::query_as(
        "SELECT grant_id, revision, access, epoch, expires_at FROM cedar_grants \
         WHERE org_id = $1 AND store = $2 AND recipient = $3 FOR UPDATE",
    )
    .bind(org)
    .bind(store)
    .bind(recipient)
    .fetch_optional(&mut *conn)
    .await
    .map_err(|err| logged("read grant", err))?;
    if let Some((id, revision, held_access, held_epoch, expires_at)) = &held {
        if reusable(
            held_access,
            *held_epoch,
            *expires_at,
            access,
            epoch,
            Utc::now(),
        ) {
            return Ok(Grant {
                id: id.clone(),
                revision: *revision,
                epoch,
                subject_epoch,
            });
        }
        revoke_grant(conn, id, *revision).await?;
    }
    let (id, revision) = issue_grant(
        conn,
        org,
        &principal_id,
        &[store],
        &actions_for(access),
        chrono::TimeDelta::days(GRANT_TTL_DAYS),
    )
    .await?;
    sqlx::query(
        "INSERT INTO cedar_grants (org_id, store, recipient, access, grant_id, revision, epoch, expires_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, now() + make_interval(days => $8::int)) \
         ON CONFLICT (org_id, store, recipient) DO UPDATE SET access = EXCLUDED.access, \
         grant_id = EXCLUDED.grant_id, revision = EXCLUDED.revision, epoch = EXCLUDED.epoch, \
         expires_at = EXCLUDED.expires_at, issued_at = now()",
    )
    .bind(org)
    .bind(store)
    .bind(recipient)
    .bind(access)
    .bind(&id)
    .bind(revision)
    .bind(epoch)
    .bind(GRANT_TTL_DAYS as i32)
    .execute(&mut *conn)
    .await
    .map_err(|err| logged("record grant", err))?;
    Ok(Grant {
        id,
        revision,
        epoch,
        subject_epoch,
    })
}

/// How long a one-call grant over several stores lives; it is revoked as
/// soon as the call's checks pass.
pub const CALL_GRANT_SECS: i64 = 300;

/// The database's second decision for one call over several stores of one
/// org (a fork and its parent): pg_cedar binds once per transaction, so
/// one short-lived grant covers exactly these stores and the actions
/// required, every `(store, action)` is required under it, and it is
/// revoked before the call goes on.
pub async fn require_all(
    conn: &mut PgConnection,
    issuer: &Issuer,
    principal: &Principal,
    org: &str,
    checks: &[(&str, &str)],
) -> Result<(), Problem> {
    let mut stores: Vec<&str> = checks.iter().map(|(s, _)| *s).collect();
    stores.sort_unstable();
    stores.dedup();
    let mut actions: Vec<&str> = checks.iter().map(|(_, a)| *a).collect();
    actions.sort_unstable();
    actions.dedup();
    let recipient = format!("{org}:{}", principal.sub());
    let (principal_id, subject_epoch) =
        ensure_principal(conn, issuer, org, &recipient, actor_kind(principal)).await?;
    let (id, revision) = issue_grant(
        conn,
        org,
        &principal_id,
        &stores,
        &actions,
        chrono::TimeDelta::seconds(CALL_GRANT_SECS),
    )
    .await?;
    let grant = Grant {
        id: id.clone(),
        revision,
        epoch: 0,
        subject_epoch,
    };
    let (first, rest) = checks.split_first().expect("at least one check");
    bind_and_require(conn, issuer, principal, &grant, first.1, org, first.0).await?;
    for (store, action) in rest {
        require(conn, action, org, store).await?;
    }
    revoke_grant(conn, &id, revision).await
}

/// Revokes one grant.
pub async fn revoke_grant(conn: &mut PgConnection, id: &str, revision: i64) -> Result<(), Problem> {
    revoke_grant_checked(conn, id, revision)
        .await
        .map_err(|e| logged("revoke_grant", e))
}

async fn revoke_grant_checked(
    conn: &mut PgConnection,
    id: &str,
    revision: i64,
) -> Result<(), sqlx::Error> {
    sqlx::query("SELECT cedar.revoke($1::uuid, $2)")
        .bind(id)
        .bind(revision)
        .execute(conn)
        .await?;
    Ok(())
}

/// Revokes the grants on `store`: all of them, or one recipient's.
pub async fn revoke_store(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    recipient: Option<&str>,
) -> Result<(), Problem> {
    revoke_store_checked(conn, org, store, recipient)
        .await
        .map_err(|e| logged("revoke_store", e))
}

pub(crate) async fn revoke_store_checked(
    conn: &mut PgConnection,
    org: &str,
    store: &str,
    recipient: Option<&str>,
) -> Result<(), sqlx::Error> {
    let grants: Vec<(String, i64)> = sqlx::query_as(
        "DELETE FROM cedar_grants WHERE org_id = $1 AND store = $2 \
         AND ($3::text IS NULL OR recipient = $3) RETURNING grant_id, revision",
    )
    .bind(org)
    .bind(store)
    .bind(recipient)
    .fetch_all(&mut *conn)
    .await?;
    for (id, revision) in grants {
        revoke_grant_checked(conn, &id, revision).await?;
    }
    Ok(())
}

/// The pg_cedar action for a daimyo store action (pg_cedar's C1 action set
/// is `state::*`; DocStore calls map onto it).
pub fn db_action(action: daimyo_authz::Action) -> &'static str {
    use daimyo_authz::Action as A;
    match action {
        A::StateRead | A::DocRead => "state::read",
        A::StateList => "state::list",
        A::StateCreate | A::DocFork | A::StoreCreate => "state::create",
        A::StateDelete | A::StoreDelete => "state::delete",
        A::StateHistory => "state::history",
        A::StateRestore => "state::restore",
        A::StateDelegate | A::StoreAttach => "state::delegate",
        _ => "state::update",
    }
}

/// The fixed pg_cedar actions an access level maps to: `read`, `write`
/// (an attachment that may write), `admin` (a user or service, which also
/// attaches the store: `state::delegate`).
pub fn actions_for(access: &str) -> Vec<&'static str> {
    // An unknown access carries the least: read.
    daimyo_kernel::grant::actions(
        daimyo_kernel::grant::Access::parse(access).unwrap_or(daimyo_kernel::grant::Access::Read),
    )
}

/// Daimyo's data-plane policy: every state action the verified grant
/// carries (pg_cedar intersects the grant chain's actions before policy,
/// and its baseline forbids anything outside the org or the grant's
/// stores). Field disclosure is not delegated to the database.
pub const DATA_POLICIES: &str = r#"@id("daimyo-grant-state")
permit (
  principal,
  action in [
    Action::"state::read",
    Action::"state::list",
    Action::"state::create",
    Action::"state::update",
    Action::"state::delete",
    Action::"state::history",
    Action::"state::restore",
    Action::"state::delegate"
  ],
  resource
);
"#;

/// pg_cedar's bundle contract (`pg_cedar_core::bundle`).
const ENGINE_VERSION: &str = "cedar-4.16.0";
const ADAPTER_VERSION: &str = "pg-cedar-v1";

/// The `PolicyBundleArtifact` for `org`, as staged: JSON with per-file
/// SHA-256 hashes. Returns `(artifact, digest of what it decides)`; the
/// digest leaves out the creation time, so an unchanged policy is never
/// restaged.
pub fn bundle(org: &str, publisher_kid: &str) -> (Vec<u8>, String) {
    let sha = |b: &str| hex::encode(Sha256::digest(b.as_bytes()));
    let artifact = serde_json::json!({
        "manifest": {
            "org_id": org,
            "publisher_kid": publisher_kid,
            "engine_version": ENGINE_VERSION,
            "adapter_version": ADAPTER_VERSION,
            "created_at": Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
            "description": "daimyo data-plane policy",
            "hashes": {"extra_schema": sha(""), "policies": sha(DATA_POLICIES)},
        },
        "extra_schema": "",
        "policies": DATA_POLICIES,
    });
    let digest = sha(&format!(
        "{ENGINE_VERSION}\n{ADAPTER_VERSION}\n{publisher_kid}\n{DATA_POLICIES}"
    ));
    (serde_json::to_vec(&artifact).expect("bundle json"), digest)
}

/// Activates daimyo's bundle for `org` in pg_cedar when the database's
/// active digest differs (read without a lock first; locked to stage). The
/// database itself remembers what is active, so a restore or another
/// database never inherits a process's memory. A stale epoch (40001) means
/// another process won: re-read.
pub async fn sync_policies(
    conn: &mut PgConnection,
    issuer: &Issuer,
    org: &str,
) -> Result<bool, Problem> {
    let unavailable = |err: sqlx::Error| {
        tracing::warn!(error = %err, org, "pg_cedar policy sync");
        Problem::new(ProblemKind::Unavailable).with_detail("the policy bundle did not activate")
    };
    let (artifact, digest) = bundle(org, &issuer.kid);
    let active: Option<String> =
        sqlx::query_scalar("SELECT digest FROM cedar_policy_sync WHERE org_id = $1")
            .bind(org)
            .fetch_optional(&mut *conn)
            .await
            .map_err(unavailable)?;
    if active.as_deref() == Some(digest.as_str()) {
        return Ok(false);
    }
    let current: Option<(i64, String)> =
        sqlx::query_as("SELECT epoch, digest FROM cedar_policy_sync WHERE org_id = $1 FOR UPDATE")
            .bind(org)
            .fetch_optional(&mut *conn)
            .await
            .map_err(unavailable)?;
    if current.as_ref().is_none_or(|(_, d)| *d != digest) {
        let signature = issuer.sign(&artifact);
        let staged: String = sqlx::query_scalar("SELECT cedar.stage($1, $2)")
            .bind(&artifact)
            .bind(&signature)
            .fetch_one(&mut *conn)
            .await
            .map_err(unavailable)?;
        let expected = current.as_ref().map_or(0, |(e, _)| *e);
        let epoch: i64 = sqlx::query_scalar("SELECT cedar.activate($1, $2, $3, NULL)")
            .bind(org)
            .bind(expected)
            .bind(&staged)
            .fetch_one(&mut *conn)
            .await
            .map_err(unavailable)?;
        sqlx::query(
            "INSERT INTO cedar_policy_sync (org_id, epoch, digest) VALUES ($1, $2, $3) \
             ON CONFLICT (org_id) DO UPDATE SET epoch = EXCLUDED.epoch, digest = EXCLUDED.digest, \
             activated_at = now()",
        )
        .bind(org)
        .bind(epoch)
        .bind(&digest)
        .execute(&mut *conn)
        .await
        .map_err(unavailable)?;
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use jsonwebtoken::{DecodingKey, Validation};

    const KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgpI5V5F/sA+yaVGQE
of026BSxAHucMKzD+5HIBzq+e1+hRANCAASe1e+6Ud0qrcU6Wz7HZXNHRCBV0ll1
sczfYardUpvoA+Fow+3pqJptPhjN1jrj3dCtrNDeC5Buw2YezPfJTOgL
-----END PRIVATE KEY-----";

    fn issuer() -> Issuer {
        Issuer::from_pem(KEY, "k1", "daimyo", "db-aud", "daimyo_engine").expect("key")
    }

    fn grant() -> Grant {
        Grant {
            id: opaque_uuid("g"),
            revision: 3,
            epoch: 4,
            subject_epoch: 7,
        }
    }

    #[test]
    fn an_assertion_is_a_pinned_short_lived_es256_jws_bound_to_the_challenge() {
        let issuer = issuer();
        let principal = Principal::Service {
            org: daimyo_types::ids::OrgName::new("acme").expect("org"),
            id: "ci:ops".to_owned(),
        };
        let claims = claims_for(&issuer, &principal, "daimyo_engine", &[1, 2, 3], &grant());
        assert_eq!(claims.exp - claims.iat, ASSERTION_TTL_SECS);
        assert!(claims.exp - claims.iat <= 60);
        assert_eq!(claims.challenge, "AQID");
        assert_eq!(claims.aud, "db-aud");
        assert_eq!(claims.grant_revision, 3);
        assert_eq!(claims.subject_epoch, 7);
        assert!(
            claims.task_id.is_none(),
            "only task assertions carry task fields"
        );
        let token = issuer.mint(&claims).expect("mint");
        let header = jsonwebtoken::decode_header(&token).expect("header");
        assert_eq!(header.alg, Algorithm::ES256);
        assert_eq!(header.typ.as_deref(), Some(ASSERTION_TYPE));
        assert_eq!(header.kid.as_deref(), Some("k1"));
        assert!(
            header.jku.is_none() && header.jwk.is_none(),
            "no token-directed key lookup"
        );
        let public = {
            use p256::pkcs8::EncodePublicKey;
            issuer
                .signer
                .verifying_key()
                .to_public_key_pem(p256::pkcs8::LineEnding::LF)
                .expect("pem")
        };
        let key = DecodingKey::from_ec_pem(public.as_bytes()).expect("key");
        let mut validation = Validation::new(Algorithm::ES256);
        validation.set_audience(&["db-aud"]);
        validation.set_issuer(&["daimyo"]);
        let decoded = jsonwebtoken::decode::<Claims>(&token, &key, &validation).expect("verifies");
        assert_eq!(decoded.claims, claims);
        // A different audience is refused.
        let mut other = Validation::new(Algorithm::ES256);
        other.set_audience(&["another-db"]);
        assert!(jsonwebtoken::decode::<Claims>(&token, &key, &other).is_err());
    }

    #[test]
    fn opaque_ids_are_stable_v5_shaped_uuids() {
        let a = opaque_uuid("acme:user:ada");
        assert_eq!(a, opaque_uuid("acme:user:ada"));
        assert_ne!(a, opaque_uuid("acme:user:bob"));
        assert_eq!(a.len(), 36);
        assert_eq!(&a[14..15], "5");
    }

    #[test]
    fn a_bundle_is_pg_cedars_signed_artifact_with_matching_hashes() {
        use p256::ecdsa::signature::Verifier;
        let (artifact, digest) = bundle("acme", "k1");
        let parsed: serde_json::Value = serde_json::from_slice(&artifact).expect("json");
        let keys: Vec<&str> = parsed
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys.len(), 3, "the closed PolicyBundleArtifact: {keys:?}");
        let manifest = &parsed["manifest"];
        assert_eq!(manifest["org_id"], "acme");
        assert_eq!(manifest["publisher_kid"], "k1");
        assert_eq!(manifest["engine_version"], ENGINE_VERSION);
        assert_eq!(manifest["adapter_version"], ADAPTER_VERSION);
        let sha = |v: &serde_json::Value| hex::encode(Sha256::digest(v.as_str().unwrap()));
        assert_eq!(manifest["hashes"]["policies"], sha(&parsed["policies"]));
        assert_eq!(
            manifest["hashes"]["extra_schema"],
            sha(&parsed["extra_schema"])
        );
        // The digest names what the bundle decides, not when it was built.
        assert_eq!(bundle("acme", "k1").1, digest);
        assert_ne!(bundle("acme", "k2").1, digest);
        // Raw r || s, verifiable by the issuer's public key.
        let issuer = issuer();
        let sig = issuer.sign(&artifact);
        assert_eq!(sig.len(), 64);
        let sig = p256::ecdsa::Signature::from_slice(&sig).expect("raw signature");
        p256::ecdsa::VerifyingKey::from(&issuer.signer)
            .verify(&artifact, &sig)
            .expect("verifies");
    }

    #[test]
    fn a_grant_scope_is_pg_cedars_closed_contract() {
        let scope = grant_scope("acme", &["notes"], &actions_for("read"), false);
        let mut keys: Vec<&str> = scope
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            [
                "actions",
                "allowed_recipient_kinds",
                "can_delegate",
                "org",
                "purpose",
                "stores"
            ]
        );
        assert_eq!(scope["stores"], serde_json::json!(["notes"]));
    }

    #[test]
    fn a_grant_is_reused_only_for_the_same_access_epoch_and_lifetime() {
        let now = Utc::now();
        let fresh = now + chrono::TimeDelta::days(20);
        assert!(reusable("read", 3, fresh, "read", 3, now));
        assert!(
            !reusable("write", 3, fresh, "read", 3, now),
            "write never serves read"
        );
        assert!(!reusable("read", 3, fresh, "write", 3, now));
        assert!(
            !reusable("read", 2, fresh, "read", 3, now),
            "an epoch bump reissues"
        );
        assert!(
            !reusable(
                "read",
                3,
                now + chrono::TimeDelta::hours(12),
                "read",
                3,
                now
            ),
            "a grant near expiry is refreshed"
        );
    }

    #[test]
    fn daimyo_actions_map_onto_the_fixed_pg_cedar_set() {
        use daimyo_authz::Action as A;
        assert_eq!(db_action(A::DocRead), "state::read");
        assert_eq!(db_action(A::DocWrite), "state::update");
        assert_eq!(db_action(A::DocMerge), "state::update");
        assert_eq!(db_action(A::StoreAttach), "state::delegate");
        assert_eq!(db_action(A::StateHistory), "state::history");
    }

    #[test]
    fn write_attachments_map_to_write_actions_only() {
        assert!(!actions_for("read").contains(&"state::update"));
        assert!(actions_for("write").contains(&"state::update"));
        assert!(!actions_for("write").contains(&"state::delegate"));
        assert!(actions_for("admin").contains(&"state::delegate"));
    }
}
